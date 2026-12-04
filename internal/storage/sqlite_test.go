package storage_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/amingeek/goworker/internal/storage"
	"github.com/amingeek/goworker/internal/task"
)

func TestSQLiteStore_SaveUpdateAndRecovery(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "test.db")

	store, err := storage.NewSQLiteStore(dbPath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	now := time.Now().Truncate(time.Second)

	// ۱. ساخت تسک‌ها با وضعیت‌های مختلف
	tPending := &task.Task{
		ID: "task-1", Type: "email", Payload: []byte("a@b.com"),
		State: task.Pending, MaxRetries: 3, RunAt: now.Add(10 * time.Second), CreatedAt: now,
	}
	tRunning := &task.Task{
		ID: "task-2", Type: "email", Payload: []byte("c@d.com"),
		State: task.Running, MaxRetries: 3, RunAt: now, CreatedAt: now,
	}
	tCompleted := &task.Task{
		ID: "task-3", Type: "email", Payload: []byte("done@d.com"),
		State: task.Completed, MaxRetries: 3, RunAt: now, CreatedAt: now,
	}

	for _, job := range []*task.Task{tPending, tRunning, tCompleted} {
		if err := store.SaveTask(ctx, job); err != nil {
			t.Fatalf("SaveTask(%s) failed: %v", job.ID, err)
		}
	}

	// ۲. تست بازیابی (فقط PENDING و RUNNING باید برگردند و به ترتیب RunAt باشند)
	unfinished, err := store.LoadUnfinishedTasks(ctx)
	if err != nil {
		t.Fatalf("LoadUnfinishedTasks failed: %v", err)
	}
	if len(unfinished) != 2 {
		t.Fatalf("expected 2 unfinished tasks, got %d", len(unfinished))
	}
	if unfinished[0].ID != "task-2" || unfinished[1].ID != "task-1" {
		t.Fatalf("unexpected order: got %s then %s", unfinished[0].ID, unfinished[1].ID)
	}

	// ۳. تست آپدیت وضعیت به COMPLETED و بررسی مجدد بازیابی
	tRunning.State = task.Completed
	tRunning.LastError = ""
	if err := store.UpdateTask(ctx, tRunning); err != nil {
		t.Fatalf("UpdateTask failed: %v", err)
	}

	unfinished, err = store.LoadUnfinishedTasks(ctx)
	if err != nil {
		t.Fatalf("LoadUnfinishedTasks after update failed: %v", err)
	}
	if len(unfinished) != 1 || unfinished[0].ID != "task-1" {
		t.Fatalf("expected only task-1 remaining, got %d tasks", len(unfinished))
	}
}
