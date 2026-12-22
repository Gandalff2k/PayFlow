package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/Gandalff2k/PayFlow/internal/platform/tracing"
)

type Task struct {
	ID       int64
	Kind     string
	Key      string
	DueAt    time.Time
	Payload  json.RawMessage
	Attempts int
}

// Handler runs inside the transaction that claimed the task; its writes commit together with the
// task's removal. It must do database work only: no network calls while rows are locked.
type Handler func(ctx context.Context, tx pgx.Tx, task Task) error

// Schedule creates or replaces the one live task for (kind, key) in the caller's transaction.
func Schedule(ctx context.Context, tx pgx.Tx, kind, key string, dueAt time.Time, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode task payload: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO scheduled_tasks (kind, key, due_at, payload) VALUES ($1, $2, $3, $4)
		ON CONFLICT (kind, key) DO UPDATE SET due_at = EXCLUDED.due_at, payload = EXCLUDED.payload, attempts = 0`,
		kind, key, dueAt, b)
	if err != nil {
		return fmt.Errorf("schedule %s/%s: %w", kind, key, err)
	}
	return nil
}

// Lock takes the (kind, key) task row, waiting for a worker that is running it. Code that changes
// what a task works on calls Lock before locking those rows itself: the worker holds the task row
// while its handler locks them, so the opposite order deadlocks.
func Lock(ctx context.Context, tx pgx.Tx, kind, key string) error {
	if _, err := tx.Exec(ctx, `SELECT 1 FROM scheduled_tasks WHERE kind = $1 AND key = $2 FOR UPDATE`, kind, key); err != nil {
		return fmt.Errorf("lock task %s/%s: %w", kind, key, err)
	}
	return nil
}

func Cancel(ctx context.Context, tx pgx.Tx, kind, key string) error {
	if _, err := tx.Exec(ctx, `DELETE FROM scheduled_tasks WHERE kind = $1 AND key = $2`, kind, key); err != nil {
		return fmt.Errorf("cancel %s/%s: %w", kind, key, err)
	}
	return nil
}

type Config struct {
	PollInterval time.Duration
	BatchSize    int
	MaxAttempts  int
	BaseBackoff  time.Duration
}

type Worker struct {
	pool     *pgxpool.Pool
	cfg      Config
	handlers map[string]Handler
	log      *slog.Logger

	tasks  *prometheus.CounterVec
	oldest *prometheus.GaugeVec
}

func NewWorker(pool *pgxpool.Pool, cfg Config, handlers map[string]Handler, log *slog.Logger, reg prometheus.Registerer) *Worker {
	w := &Worker{
		pool: pool, cfg: cfg, handlers: handlers, log: log,
		tasks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "scheduler_tasks_total", Help: "Scheduled tasks run, by kind and result.",
		}, []string{"kind", "result"}),
		oldest: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "scheduler_oldest_due_seconds", Help: "How long the oldest due task of each kind has waited.",
		}, []string{"kind"}),
	}
	reg.MustRegister(w.tasks, w.oldest)
	return w
}

func (w *Worker) Run(ctx context.Context) error {
	for {
		n, err := w.round(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			w.log.WarnContext(ctx, "scheduler round failed", slog.Any("error", err))
		}
		if err == nil && n == w.cfg.BatchSize {
			continue
		}
		w.updateLag(ctx)
		t := time.NewTimer(w.cfg.PollInterval)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

// round claims due tasks and runs each in its own savepoint: one failing task rolls back only
// its own work, and the batch's transaction keeps the others' results.
func (w *Worker) round(ctx context.Context) (int, error) {
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	tasks, err := claim(ctx, tx, w.cfg.BatchSize)
	if err != nil {
		return 0, err
	}
	for _, task := range tasks {
		if err := w.runOne(ctx, tx, task); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	return len(tasks), nil
}

func claim(ctx context.Context, tx pgx.Tx, limit int) ([]Task, error) {
	rows, err := tx.Query(ctx, `
		SELECT id, kind, key, due_at, payload, attempts
		FROM scheduled_tasks
		WHERE due_at <= now()
		ORDER BY due_at
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("claim tasks: %w", err)
	}
	defer rows.Close()
	var out []Task
	for rows.Next() {
		var t Task
		if err := rows.Scan(&t.ID, &t.Kind, &t.Key, &t.DueAt, &t.Payload, &t.Attempts); err != nil {
			return nil, fmt.Errorf("scan task: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim tasks: %w", err)
	}
	return out, nil
}

// runOne returns an error only when the batch transaction itself is broken.
func (w *Worker) runOne(ctx context.Context, tx pgx.Tx, task Task) error {
	// A task runs long after the request that scheduled it: its own trace.
	ctx, span := tracing.StartRoot(ctx, "task "+task.Kind, attribute.String("payflow.task.key", task.Key))
	defer span.End()
	sp, err := tx.Begin(ctx)
	if err != nil {
		return fmt.Errorf("savepoint: %w", err)
	}
	// Deleted before the handler runs, so a handler that schedules the same (kind, key) again
	// creates a fresh task instead of having it deleted afterwards.
	_, err = sp.Exec(ctx, `DELETE FROM scheduled_tasks WHERE id = $1`, task.ID)
	if err == nil {
		err = w.handle(ctx, sp, task)
	}
	if err == nil {
		if err = sp.Commit(ctx); err != nil {
			return fmt.Errorf("release savepoint: %w", err)
		}
		w.tasks.WithLabelValues(task.Kind, "done").Inc()
		return nil
	}

	if rbErr := sp.Rollback(ctx); rbErr != nil {
		return fmt.Errorf("rollback savepoint: %w", rbErr)
	}
	span.SetStatus(codes.Error, err.Error())
	return w.retryLater(ctx, tx, task, err)
}

func (w *Worker) handle(ctx context.Context, tx pgx.Tx, task Task) error {
	h, ok := w.handlers[task.Kind]
	if !ok {
		return fmt.Errorf("no handler for task kind %q", task.Kind)
	}
	return h(ctx, tx, task)
}

// retryLater pushes the task back with exponential backoff; after MaxAttempts it is parked at
// due_at = infinity, visible in the table for an operator, and never claimed again.
func (w *Worker) retryLater(ctx context.Context, tx pgx.Tx, task Task, cause error) error {
	attempts := task.Attempts + 1
	log := w.log.With(slog.String("kind", task.Kind), slog.String("key", task.Key), slog.Int("attempts", attempts), slog.Any("error", cause))
	var err error
	if attempts >= w.cfg.MaxAttempts {
		_, err = tx.Exec(ctx, `UPDATE scheduled_tasks SET attempts = $2, due_at = 'infinity' WHERE id = $1`, task.ID, attempts)
		log.ErrorContext(ctx, "scheduled task parked after repeated failures")
		w.tasks.WithLabelValues(task.Kind, "parked").Inc()
	} else {
		backoff := w.cfg.BaseBackoff << min(attempts-1, 16)
		_, err = tx.Exec(ctx, `UPDATE scheduled_tasks SET attempts = $2, due_at = now() + $3 * interval '1 millisecond' WHERE id = $1`,
			task.ID, attempts, backoff.Milliseconds())
		log.WarnContext(ctx, "scheduled task failed, retrying", slog.Duration("retry_in", backoff))
		w.tasks.WithLabelValues(task.Kind, "failed").Inc()
	}
	if err != nil {
		return errors.Join(cause, fmt.Errorf("reschedule task %d: %w", task.ID, err))
	}
	return nil
}

func (w *Worker) updateLag(ctx context.Context) {
	rows, err := w.pool.Query(ctx, `
		SELECT kind, extract(epoch FROM now() - min(due_at))::float8
		FROM scheduled_tasks WHERE due_at <= now() GROUP BY kind`)
	if err != nil {
		return
	}
	defer rows.Close()
	w.oldest.Reset()
	for rows.Next() {
		var (
			kind string
			secs float64
		)
		if rows.Scan(&kind, &secs) == nil {
			w.oldest.WithLabelValues(kind).Set(secs)
		}
	}
}
