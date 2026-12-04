package scheduler_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amingeek/goworker/internal/scheduler"
	"github.com/amingeek/goworker/internal/task"
)

func TestWorkerPool_ExecuteSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pool := scheduler.NewWorkerPool(2, 10, 10*time.Millisecond, 50*time.Millisecond, nil, nil, nil)

	var executed int32
	done := make(chan struct{})

	pool.RegisterHandler("email", func(ctx context.Context, payload []byte) error {
		atomic.AddInt32(&executed, 1)
		close(done)
		return nil
	})

	pool.Start(ctx)
	defer pool.Stop()

	job := &task.Task{
		ID:         "job-1",
		Type:       "email",
		Payload:    []byte("hello"),
		MaxRetries: 3,
	}
	pool.Submit(job)

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for task execution")
	}

	if atomic.LoadInt32(&executed) != 1 {
		t.Fatalf("expected 1 execution, got %d", executed)
	}
}

func TestWorkerPool_RetryAndDLQ(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	retryCh := make(chan *task.Task, 5)
	dlqCh := make(chan *task.Task, 1)

	onRetry := func(tk *task.Task) {
		retryCh <- tk
	}
	onDLQ := func(tk *task.Task) {
		dlqCh <- tk
	}

	pool := scheduler.NewWorkerPool(2, 10, 10*time.Millisecond, 50*time.Millisecond, onRetry, onDLQ, nil)

	pool.RegisterHandler("fail_job", func(ctx context.Context, payload []byte) error {
		return errors.New("temporary failure")
	})

	pool.Start(ctx)
	defer pool.Stop()

	job := &task.Task{
		ID:         "job-fail",
		Type:       "fail_job",
		MaxRetries: 2,
	}

	// تلاش اول: باید وارد onRetry شود
	pool.Submit(job)
	select {
	case tk := <-retryCh:
		if tk.State != task.Failed || tk.Retries != 1 {
			t.Fatalf("expected Failed with 1 retry, got state=%s retries=%d", tk.State, tk.Retries)
		}
		// تلاش دوم: باید به سقف MaxRetries برسد و وارد DLQ شود
		pool.Submit(tk)
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for retry callback")
	}

	select {
	case tk := <-dlqCh:
		if tk.State != task.DLQ || tk.Retries != 2 {
			t.Fatalf("expected DLQ with 2 retries, got state=%s retries=%d", tk.State, tk.Retries)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for DLQ callback")
	}
}
