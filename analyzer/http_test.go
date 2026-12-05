package analyzer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func setupTestServer(workerCount, queueCapacity int, taskTimeout time.Duration) (*Service, *httptest.Server) {
	service := NewServiceWithOptions(NewInMemoryStorage(), workerCount, queueCapacity, taskTimeout)
	service.Start()
	handler := NewHandler(service)
	server := httptest.NewServer(handler.Routes())
	return service, server
}

func TestHTTP_CreateAndRetrieveTask_AsyncIntegration(t *testing.T) {
	service, server := setupTestServer(3, 10, 5*time.Second)
	defer server.Close()
	defer service.Shutdown()

	body := bytes.NewBufferString(`{"input": "Hello Go HTTP server"}`)
	resp, err := http.Post(server.URL+"/tasks", "application/json", body)
	if err != nil {
		t.Fatalf("ошибка POST /tasks: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("ожидался статус 202 Accepted, получен %d", resp.StatusCode)
	}

	var created Task
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatalf("ошибка декодирования JSON: %v", err)
	}
	if created.ID != 1 {
		t.Fatalf("ожидался ID=1, получен %d", created.ID)
	}

	service.Shutdown()

	getResp, err := http.Get(fmt.Sprintf("%s/tasks/%d", server.URL, created.ID))
	if err != nil {
		t.Fatalf("ошибка GET /tasks/{id}: %v", err)
	}
	defer getResp.Body.Close()

	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("ожидался статус 200 OK, получен %d", getResp.StatusCode)
	}

	var fetched Task
	if err := json.NewDecoder(getResp.Body).Decode(&fetched); err != nil {
		t.Fatalf("ошибка декодирования ответа GET: %v", err)
	}
	if fetched.State != StateCompleted {
		t.Errorf("ожидался статус %s, получен %s", StateCompleted, fetched.State)
	}
	if fetched.Result == nil || fetched.Result.WordCount != 4 {
		t.Errorf("некорректный результат анализа: %+v", fetched.Result)
	}
}

func TestHTTP_ValidationAndNotFound(t *testing.T) {
	service, server := setupTestServer(2, 5, 5*time.Second)
	defer server.Close()
	defer service.Shutdown()

	resp1, err := http.Post(server.URL+"/tasks", "application/json", bytes.NewBufferString(`{"input": `))
	if err != nil {
		t.Fatal(err)
	}
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusBadRequest {
		t.Errorf("ожидался статус 400 для битого JSON, получен %d", resp1.StatusCode)
	}

	resp2, err := http.Post(server.URL+"/tasks", "application/json", bytes.NewBufferString(`{"input": "   "}`))
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Errorf("ожидался статус 400 для пустого текста, получен %d", resp2.StatusCode)
	}

	resp3, err := http.Get(server.URL + "/tasks/999")
	if err != nil {
		t.Fatal(err)
	}
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusNotFound {
		t.Errorf("ожидался статус 404 для несуществующей задачи, получен %d", resp3.StatusCode)
	}
}

func TestHTTP_ConcurrentRequests(t *testing.T) {
	service, server := setupTestServer(4, 50, 5*time.Second)
	defer server.Close()
	defer service.Shutdown()

	const requests = 20
	var wg sync.WaitGroup
	wg.Add(requests)

	for i := 0; i < requests; i++ {
		go func(idx int) {
			defer wg.Done()
			payload := fmt.Sprintf(`{"input": "Concurrent HTTP request %d"}`, idx)
			resp, err := http.Post(server.URL+"/tasks", "application/json", bytes.NewBufferString(payload))
			if err != nil {
				t.Errorf("ошибка POST: %v", err)
				return
			}
			var task Task
			_ = json.NewDecoder(resp.Body).Decode(&task)
			resp.Body.Close()

			getResp, err := http.Get(fmt.Sprintf("%s/tasks/%d", server.URL, task.ID))
			if err == nil {
				getResp.Body.Close()
			}
		}(i)
	}

	wg.Wait()
}

func TestHTTP_QueueFull(t *testing.T) {
	service := NewServiceWithOptions(NewInMemoryStorage(), 2, 1, 5*time.Second)
	blockWorkers := make(chan struct{})
	workersStarted := make(chan struct{}, 2)

	service.processHook = func(ctx context.Context, taskID int) {
		workersStarted <- struct{}{}
		<-blockWorkers
	}
	service.Start()

	server := httptest.NewServer(NewHandler(service).Routes())
	defer server.Close()

	for i := 0; i < 3; i++ {
		resp, err := http.Post(server.URL+"/tasks", "application/json", bytes.NewBufferString(`{"input": "fill queue"}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("задача %d должна быть принята (202), получено %d", i, resp.StatusCode)
		}
		if i < 2 {
			<-workersStarted
		}
	}

	respFull, err := http.Post(server.URL+"/tasks", "application/json", bytes.NewBufferString(`{"input": "overflow"}`))
	if err != nil {
		t.Fatal(err)
	}
	respFull.Body.Close()
	if respFull.StatusCode != http.StatusTooManyRequests {
		t.Errorf("ожидался статус 429 при переполнении очереди, получен %d", respFull.StatusCode)
	}

	close(blockWorkers)
	service.Shutdown()
}

func TestContext_TaskCancellation(t *testing.T) {
	service := NewServiceWithOptions(NewInMemoryStorage(), 2, 5, 5*time.Second)
	started := make(chan struct{})
	canceledObserved := make(chan struct{})

	service.processHook = func(ctx context.Context, taskID int) {
		close(started)
		<-ctx.Done()
		close(canceledObserved)
	}
	service.Start()

	server := httptest.NewServer(NewHandler(service).Routes())
	defer server.Close()

	resp, _ := http.Post(server.URL+"/tasks", "application/json", bytes.NewBufferString(`{"input": "cancel me"}`))
	var created Task
	_ = json.NewDecoder(resp.Body).Decode(&created)
	resp.Body.Close()

	<-started

	req, _ := http.NewRequest(http.MethodDelete, fmt.Sprintf("%s/tasks/%d", server.URL, created.ID), nil)
	delResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("ошибка DELETE /tasks/{id}: %v", err)
	}
	delResp.Body.Close()

	<-canceledObserved
	service.Shutdown()

	finalTask, _ := service.GetTask(created.ID)
	if finalTask.State != StateCanceled {
		t.Errorf("отмененная задача должна быть в статусе %s, получено %s", StateCanceled, finalTask.State)
	}
	if finalTask.State == StateCompleted {
		t.Errorf("отмененная задача не должна помечаться как Completed")
	}
}

func TestContext_TaskTimeout(t *testing.T) {

	service := NewServiceWithOptions(NewInMemoryStorage(), 2, 5, 30*time.Millisecond)
	service.processHook = func(ctx context.Context, taskID int) {
		<-ctx.Done()
	}
	service.Start()

	task, _ := service.CreateTask("slow task")
	if err := service.SubmitTask(task.ID); err != nil {
		t.Fatal(err)
	}

	service.Shutdown()

	finalTask, _ := service.GetTask(task.ID)
	if finalTask.State != StateCanceled {
		t.Errorf("задача с истекшим таймаутом должна перейти в %s, получено %s", StateCanceled, finalTask.State)
	}
}

func TestGracefulShutdown_AndRejectAfterShutdown(t *testing.T) {
	service := NewServiceWithOptions(NewInMemoryStorage(), 2, 5, 5*time.Second)
	blockWorker := make(chan struct{})
	workerStarted := make(chan struct{})

	service.processHook = func(ctx context.Context, taskID int) {
		close(workerStarted)
		<-blockWorker
	}
	service.Start()

	server := httptest.NewServer(NewHandler(service).Routes())
	defer server.Close()

	resp, _ := http.Post(server.URL+"/tasks", "application/json", bytes.NewBufferString(`{"input": "shutdown test"}`))
	resp.Body.Close()
	<-workerStarted

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelShort()

	err := service.ShutdownWithContext(shortCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("ожидалась ошибка context.DeadlineExceeded при таймауте остановки, получено %v", err)
	}

	respAfter, err := http.Post(server.URL+"/tasks", "application/json", bytes.NewBufferString(`{"input": "after shutdown"}`))
	if err != nil {
		t.Fatal(err)
	}
	respAfter.Body.Close()
	if respAfter.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("ожидался статус 503 Service Unavailable после остановки, получен %d", respAfter.StatusCode)
	}

	close(blockWorker)
	service.Shutdown()
}
