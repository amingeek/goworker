package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/amingeek/goworker/internal/queue"
	"github.com/amingeek/goworker/internal/scheduler"
	"github.com/amingeek/goworker/internal/storage"
	"github.com/amingeek/goworker/internal/task"
)

func main() {
	store, err := storage.NewSQLiteStore("goworker.db")
	if err != nil {
		log.Fatalf("failed to init storage: %v", err)
	}
	defer store.Close()

	NewQueue := queue.NewSafeQueue()

	onRetry := func(t *task.Task) {
		log.Printf("[RETRY] Task %s failed (Attempt %d/%d). Next run at %s",
			t.ID, t.Retries, t.MaxRetries, t.RunAt.Format("15:04:05.000"))
		NewQueue.Push(t)
	}

	onDLQ := func(t *task.Task) {
		log.Printf("[DLQ] Task %s permanently failed: %s", t.ID, t.LastError)
	}

	base := 100 * time.Millisecond
	delay := 2 * time.Second
	WorkerPool := scheduler.NewWorkerPool(3, 10, base, delay, onRetry, onDLQ, store)
	Dispatcher := scheduler.NewDispatcher(NewQueue, WorkerPool, 50*time.Millisecond)

	WorkerPool.RegisterHandler("email", func(ctx context.Context, payload []byte) error {
		log.Printf("Sending email to: %s", string(payload))
		time.Sleep(50 * time.Millisecond)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	unfinished, err := store.LoadUnfinishedTasks(ctx)
	if err != nil {
		log.Fatalf("failed to load unfinished tasks: %v", err)
	}
	for _, t := range unfinished {
		NewQueue.Push(t)
	}
	log.Printf("[RECOVERY] Loaded %d unfinished tasks from storage", len(unfinished))

	WorkerPool.Start(ctx)
	Dispatcher.Start(ctx)

	now := time.Now()
	newTask := &task.Task{
		ID:         fmt.Sprintf("task-%d", now.Unix()),
		Type:       "email",
		Payload:    []byte("test@example.com"),
		State:      task.Pending,
		RunAt:      now.Add(10 * time.Second),
		CreatedAt:  now,
		MaxRetries: 3,
	}
	if err := store.SaveTask(ctx, newTask); err != nil {
		log.Fatalf("failed to save task: %v", err)
	}
	NewQueue.Push(newTask)

	log.Println("GoWorker is running. Press Ctrl+C to exit.")

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	<-sigCh

	log.Println("\nShutdown signal received. Shutting down...")
	cancel()
	Dispatcher.Stop()
	WorkerPool.Stop()
	log.Println("GoWorker stopped cleanly.")
}
