package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/amingeek/goworker/internal/queue"
	"github.com/amingeek/goworker/internal/scheduler"
	"github.com/amingeek/goworker/internal/storage"
	"github.com/amingeek/goworker/internal/task"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {

	workers := flag.Int("workers", 3, "number of concurrent workers")
	dbPath := flag.String("db", "goworker.db", "path to SQLite database file")
	metricsAddr := flag.String("metrics-addr", ":9090", "address for Prometheus metrics server")
	demo := flag.Bool("demo", false, "enqueue a sample task on startup")
	flag.Parse()

	store, err := storage.NewSQLiteStore(*dbPath)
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
	WorkerPool := scheduler.NewWorkerPool(*workers, 10, base, delay, onRetry, onDLQ, store)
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

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())

	metricsSrv := &http.Server{
		Addr:    *metricsAddr,
		Handler: mux,
	}

	go func() {
		log.Printf("Metrics server listening on %s/metrics", *metricsAddr)
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[METRICS] server error: %v", err)
		}
	}()

	if *demo {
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
	}

	log.Println("GoWorker is running. Press Ctrl+C to exit.")
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	<-sigCh
	log.Println("\nShutdown signal received. Shutting down...")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("[METRICS] shutdown error: %v", err)
	}

	cancel()
	Dispatcher.Stop()
	WorkerPool.Stop()
	log.Println("GoWorker stopped cleanly.")

}
