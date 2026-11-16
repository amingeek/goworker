package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/amingeek/goworker/internal/queue"
	"github.com/amingeek/goworker/internal/scheduler"
	"github.com/amingeek/goworker/internal/task"
)

func onRetry(t *task.Task) {
	log.Printf("Task %s retry queue", t.ID)
}

func onDLQ(t *task.Task) {
	log.Printf("Task %s on DLQ", t.ID)
}

func main() {

	NewQueue := queue.NewSafeQueue()

	base := time.Millisecond * 100
	delay := time.Second * 2
	WorkerPool := scheduler.NewWorkerPool(3, 10, base, delay, onRetry, onDLQ)

	Dispatcher := scheduler.NewDispatcher(NewQueue, WorkerPool, time.Millisecond*50)

	WorkerPool.RegisterHandler("email", func(ctx context.Context, payload []byte) error {
		log.Printf("Sending email to: %s", string(payload))

		time.Sleep(50 * time.Millisecond)

		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())

	defer cancel()
	WorkerPool.Start(ctx)
	Dispatcher.Start(ctx)

	// Test Task :

	NewQueue.Push(&task.Task{
		ID:         "task-1",
		Type:       "email",
		Payload:    []byte("test@example.com"),
		RunAt:      time.Now(),
		MaxRetries: 3,
	})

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
