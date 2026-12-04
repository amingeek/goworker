package storage

import (
	"context"
	"database/sql"
	"github.com/amingeek/goworker/internal/task"
	_ "github.com/mattn/go-sqlite3"
)

type SQLiteStore struct {
	db *sql.DB
}

func NewSQLiteStore(dbPath string) (*SQLiteStore, error) {
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;"); err != nil {
		return nil, err
	}

	if _, err := db.Exec("CREATE TABLE IF NOT EXISTS tasks (\n\tid TEXT PRIMARY KEY,\n\ttype TEXT NOT NULL,\n\tpayload BLOB,\n\tstate TEXT NOT NULL,\n\tmax_retries INTEGER NOT NULL,\n\tretries INTEGER NOT NULL,\n\trun_at DATETIME NOT NULL,\n\tcreated_at DATETIME NOT NULL,\n\tlast_error TEXT\n);"); err != nil {
		return nil, err
	}
	return &SQLiteStore{db: db}, nil

}
func (s *SQLiteStore) Close() error {
	return s.db.Close()
}
func (s *SQLiteStore) SaveTask(ctx context.Context, t *task.Task) error {
	query := `
		INSERT INTO tasks (id, type, payload, state, max_retries, retries, run_at, created_at, last_error)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`
	_, err := s.db.ExecContext(ctx, query,
		t.ID, t.Type, t.Payload, t.State, t.MaxRetries, t.Retries, t.RunAt, t.CreatedAt, t.LastError,
	)
	return err
}

func (s *SQLiteStore) UpdateTask(ctx context.Context, t *task.Task) error {
	query := `
		UPDATE tasks
		SET state = ?, retries = ?, run_at = ?, last_error = ?
		WHERE id = ?
	`
	_, err := s.db.ExecContext(ctx, query,
		t.State, t.Retries, t.RunAt, t.LastError, t.ID,
	)
	return err
}

func (s *SQLiteStore) LoadUnfinishedTasks(ctx context.Context) ([]*task.Task, error) {

	query := `
    SELECT id, type, payload, state, max_retries, retries, run_at, created_at, last_error
    FROM tasks
    WHERE state IN ('PENDING', 'RUNNING', 'FAILED')
    ORDER BY run_at ASC
`
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []*task.Task
	for rows.Next() {
		var t task.Task
		var lastErr sql.NullString
		err := rows.Scan(
			&t.ID, &t.Type, &t.Payload, &t.State,
			&t.MaxRetries, &t.Retries, &t.RunAt, &t.CreatedAt, &lastErr,
		)
		if err != nil {
			return nil, err
		}
		if lastErr.Valid {
			t.LastError = lastErr.String
		}
		tasks = append(tasks, &t)
	}
	return tasks, rows.Err()
}
