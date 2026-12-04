package scheduler_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amingeek/goworker/internal/queue"
	"github.com/amingeek/goworker/internal/scheduler"
	"github.com/amingeek/goworker/internal/task"
)

func TestDispatcher_DispatchesReadyTasks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	q := queue.NewSafeQueue()
	pool := scheduler.NewWorkerPool(2, 10, 10*time.Millisecond, 50*time.Millisecond, nil, nil, nil)
	dispatcher := scheduler.NewDispatcher(q, pool, 20*time.Millisecond)

	var count int32
	done := make(chan struct{})

	pool.RegisterHandler("ping", func(ctx context.Context, payload []byte) error {
		if atomic.AddInt32(&count, 1) == 2 {
			close(done)
		}
		return nil
	})

	pool.Start(ctx)
	dispatcher.Start(ctx)
	defer func() {
		cancel()
		dispatcher.Stop()
		pool.Stop()
	}()

	now := time.Now()
	q.Push(&task.Task{ID: "t1", Type: "ping", RunAt: now, MaxRetries: 1})
	q.Push(&task.Task{ID: "t2", Type: "ping", RunAt: now.Add(50 * time.Millisecond), MaxRetries: 1})

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatalf("timed out waiting for tasks, executed=%d", atomic.LoadInt32(&count))
	}
}

func TestDispatcher_RespectsFutureRunAt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	q := queue.NewSafeQueue()
	pool := scheduler.NewWorkerPool(2, 10, 10*time.Millisecond, 50*time.Millisecond, nil, nil, nil)
	dispatcher := scheduler.NewDispatcher(q, pool, 20*time.Millisecond)

	var executed int32
	pool.RegisterHandler("future", func(ctx context.Context, payload []byte) error {
		atomic.AddInt32(&executed, 1)
		return nil
	})

	pool.Start(ctx)
	dispatcher.Start(ctx)
	defer func() {
		cancel()
		dispatcher.Stop()
		pool.Stop()
	}()

	q.Push(&task.Task{
		ID:         "future-task",
		Type:       "future",
		RunAt:      time.Now().Add(500 * time.Millisecond),
		MaxRetries: 1,
	})

	time.Sleep(100 * time.Millisecond)
	if atomic.LoadInt32(&executed) != 0 {
		t.Fatal("future task executed too early")
	}
}
