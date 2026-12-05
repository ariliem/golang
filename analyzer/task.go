package analyzer

import "errors"

type State string

const (
	StatePending    State = "Pending"
	StateQueued     State = "Queued"
	StateProcessing State = "Processing"
	StateCompleted  State = "Completed"
	StateCanceled   State = "Canceled"
)

var (
	ErrEmptyInput        = errors.New("текст не может быть пустым или не должны быть только пробелы")
	ErrTaskNotFound      = errors.New("задачи с такой айдишкой нет")
	ErrInvalidTransition = errors.New("недопустимый переход состояния или повторная обработка")
	ErrQueueFull         = errors.New("очередь задач переполнена")
	ErrServiceStopped    = errors.New("пул воркеров остановлен, новые задачи не принимаются")
	ErrServiceNotStarted = errors.New("пул воркеров еще не запущен")
	ErrTaskCanceled      = errors.New("выполнение задачи отменено или истек таймаут")
)

type Result struct {
	WordCount   int    `json:"word_count"`
	CharCount   int    `json:"char_count"`
	VowelCount  int    `json:"vowel_count"`
	LongestWord string `json:"longest_word"`
}

type Task struct {
	ID     int     `json:"id"`
	Input  string  `json:"input"`
	State  State   `json:"status"`
	Result *Result `json:"result,omitempty"`
	Error  string  `json:"error,omitempty"`
}

func (t Task) CanProcess() bool {
	return t.State == StatePending
}

func (t Task) CanSubmit() bool {
	return t.State == StatePending
}

func (t *Task) TransitionTo(newState State) error {
	switch t.State {
	case StatePending:
		if newState == StateQueued || newState == StateProcessing || newState == StateCanceled {
			t.State = newState
			return nil
		}
	case StateQueued:
		if newState == StateProcessing || newState == StatePending || newState == StateCanceled {
			t.State = newState
			return nil
		}
	case StateProcessing:
		if newState == StateCompleted || newState == StateCanceled {
			t.State = newState
			return nil
		}
	}
	return ErrInvalidTransition
}
