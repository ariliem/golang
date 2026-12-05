package analyzer

import (
	"context"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	DefaultWorkerCount   = 3
	DefaultQueueCapacity = 10
	DefaultTaskTimeout   = 5 * time.Second
)

type Service struct {
	repo   TaskRepository
	nextID int

	workerCount int
	queue       chan int
	taskTimeout time.Duration

	mu          sync.Mutex
	stateMu     sync.Mutex
	wg          sync.WaitGroup
	cancelFuncs map[int]context.CancelFunc

	poolCtx    context.Context
	poolCancel context.CancelFunc

	started bool
	stopped bool

	processHook func(ctx context.Context, taskID int)
}

func NewService(repo TaskRepository) *Service {
	return NewServiceWithConfig(repo, DefaultWorkerCount, DefaultQueueCapacity)
}

func NewServiceWithConfig(repo TaskRepository, workerCount, queueCapacity int) *Service {
	return NewServiceWithOptions(repo, workerCount, queueCapacity, DefaultTaskTimeout)
}

func NewServiceWithOptions(repo TaskRepository, workerCount, queueCapacity int, taskTimeout time.Duration) *Service {
	if workerCount < 2 {
		workerCount = 2
	}
	if queueCapacity < 1 {
		queueCapacity = 1
	}
	if taskTimeout <= 0 {
		taskTimeout = DefaultTaskTimeout
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{
		repo:        repo,
		nextID:      1,
		workerCount: workerCount,
		queue:       make(chan int, queueCapacity),
		taskTimeout: taskTimeout,
		cancelFuncs: make(map[int]context.CancelFunc),
		poolCtx:     ctx,
		poolCancel:  cancel,
	}
}

func (s *Service) Start() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started || s.stopped {
		return
	}
	s.started = true

	for i := 0; i < s.workerCount; i++ {
		s.wg.Add(1)
		go s.worker()
	}
}

func (s *Service) worker() {
	defer s.wg.Done()

	for taskID := range s.queue {
		s.executeTask(taskID)
	}
}

func (s *Service) CreateTask(input string) (*Task, error) {
	if strings.TrimSpace(input) == "" {
		return nil, ErrEmptyInput
	}

	s.mu.Lock()
	id := s.nextID
	s.nextID++
	s.mu.Unlock()

	task := &Task{
		ID:    id,
		Input: input,
		State: StatePending,
	}

	s.repo.Save(task)
	return task, nil
}

func (s *Service) GetTask(id int) (*Task, error) {
	return s.repo.GetByID(id)
}

func (s *Service) SubmitTask(id int) error {
	return s.SubmitTaskWithContext(context.Background(), id)
}

func (s *Service) SubmitTaskWithContext(ctx context.Context, id int) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.started {
		return ErrServiceNotStarted
	}
	if s.stopped {
		return ErrServiceStopped
	}

	s.stateMu.Lock()
	task, err := s.repo.GetByID(id)
	if err != nil {
		s.stateMu.Unlock()
		return err
	}
	if !task.CanSubmit() {
		s.stateMu.Unlock()
		return ErrInvalidTransition
	}
	if err := task.TransitionTo(StateQueued); err != nil {
		s.stateMu.Unlock()
		return err
	}
	s.repo.Save(task)
	s.stateMu.Unlock()

	select {
	case <-ctx.Done():
		s.stateMu.Lock()
		_ = task.TransitionTo(StatePending)
		s.repo.Save(task)
		s.stateMu.Unlock()
		return ctx.Err()
	case s.queue <- id:
		return nil
	default:
		s.stateMu.Lock()
		_ = task.TransitionTo(StatePending)
		s.repo.Save(task)
		s.stateMu.Unlock()
		return ErrQueueFull
	}
}

func (s *Service) CancelTask(id int) error {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	task, err := s.repo.GetByID(id)
	if err != nil {
		return err
	}

	if cancel, exists := s.cancelFuncs[id]; exists {
		cancel()
		delete(s.cancelFuncs, id)
	}

	if task.State == StatePending || task.State == StateQueued || task.State == StateProcessing {
		_ = task.TransitionTo(StateCanceled)
		task.Error = ErrTaskCanceled.Error()
		s.repo.Save(task)
		return nil
	}

	return ErrInvalidTransition
}

func (s *Service) ProcessTask(id int) (*Task, error) {
	s.stateMu.Lock()
	task, err := s.repo.GetByID(id)
	if err != nil {
		s.stateMu.Unlock()
		return nil, err
	}

	if !task.CanProcess() {
		s.stateMu.Unlock()
		return nil, ErrInvalidTransition
	}

	if err := task.TransitionTo(StateProcessing); err != nil {
		s.stateMu.Unlock()
		return nil, err
	}
	s.repo.Save(task)
	s.stateMu.Unlock()

	result, err := analyzeTextWithContext(context.Background(), task.Input)
	if err != nil {
		return nil, err
	}

	s.stateMu.Lock()
	task.Result = &result
	_ = task.TransitionTo(StateCompleted)
	s.repo.Save(task)
	s.stateMu.Unlock()

	return task, nil
}

func (s *Service) executeTask(id int) {
	s.stateMu.Lock()
	task, err := s.repo.GetByID(id)
	if err != nil || task.State == StateCanceled {
		s.stateMu.Unlock()
		return
	}
	if err := task.TransitionTo(StateProcessing); err != nil {
		s.stateMu.Unlock()
		return
	}
	s.repo.Save(task)

	ctx, cancel := context.WithTimeout(s.poolCtx, s.taskTimeout)
	s.cancelFuncs[id] = cancel
	s.stateMu.Unlock()

	defer func() {
		cancel()
		s.stateMu.Lock()
		delete(s.cancelFuncs, id)
		s.stateMu.Unlock()
	}()

	if s.processHook != nil {
		s.processHook(ctx, id)
	}

	result, err := analyzeTextWithContext(ctx, task.Input)

	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	latest, getErr := s.repo.GetByID(id)
	if getErr != nil || latest.State == StateCanceled {
		return
	}

	if err != nil {
		_ = latest.TransitionTo(StateCanceled)
		latest.Error = err.Error()
		s.repo.Save(latest)
		return
	}

	latest.Result = &result
	_ = latest.TransitionTo(StateCompleted)
	s.repo.Save(latest)
}

func (s *Service) Shutdown() {
	_ = s.ShutdownWithContext(context.Background())
}

func (s *Service) ShutdownWithContext(ctx context.Context) error {
	s.mu.Lock()
	if !s.started || s.stopped {
		s.mu.Unlock()
		return nil
	}
	s.stopped = true
	close(s.queue)
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.poolCancel()
		return nil
	case <-ctx.Done():
		s.poolCancel()
		return ctx.Err()
	}
}

func analyzeTextWithContext(ctx context.Context, text string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	charCount := utf8.RuneCountInString(text)
	words := strings.Fields(text)
	wordCount := len(words)

	longestWord := ""
	for _, w := range words {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		cleanWord := strings.TrimFunc(w, func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsNumber(r)
		})
		if utf8.RuneCountInString(cleanWord) > utf8.RuneCountInString(longestWord) {
			longestWord = cleanWord
		}
	}

	vowelCount := 0
	vowels := "aeiouyаеёиоуыэюя"
	for _, r := range strings.ToLower(text) {
		if strings.ContainsRune(vowels, r) {
			vowelCount++
		}
	}

	return Result{
		WordCount:   wordCount,
		CharCount:   charCount,
		VowelCount:  vowelCount,
		LongestWord: longestWord,
	}, nil
}
