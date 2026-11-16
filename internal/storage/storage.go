package storage

import (
	"context"

	"github.com/amingeek/goworker/internal/task"
)

type Store interface {
	SaveTask(ctx context.Context, t *task.Task) error

	UpdateTask(ctx context.Context, t *task.Task) error

	LoadUnfinishedTasks(ctx context.Context) ([]*task.Task, error)

	Close() error
}
