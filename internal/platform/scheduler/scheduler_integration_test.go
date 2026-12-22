//go:build integration

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/testinfra"
	"github.com/Gandalff2k/PayFlow/migrations"
)

var pg *testinfra.Postgres

func TestMain(m *testing.M) {
	var err error
	if pg, err = testinfra.StartPostgres(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	pg.Stop()
	os.Exit(code)
}

var cfg = Config{PollInterval: 20 * time.Millisecond, BatchSize: 10, MaxAttempts: 3, BaseBackoff: 50 * time.Millisecond}

func setup(t *testing.T) *pgxpool.Pool {
	t.Helper()
	_, pool := pg.NewDatabase(t, migrations.Billing())
	if _, err := pool.Exec(t.Context(), `CREATE TABLE runs (key text NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	return pool
}

func scheduleN(t *testing.T, pool *pgxpool.Pool, kind string, n int) {
	t.Helper()
	err := db.InTx(t.Context(), pool, func(tx pgx.Tx) error {
		for i := range n {
			if err := Schedule(t.Context(), tx, kind, fmt.Sprint(i), time.Now(), map[string]int{"i": i}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func recordRun(ctx context.Context, tx pgx.Tx, task Task) error {
	_, err := tx.Exec(ctx, `INSERT INTO runs (key) VALUES ($1)`, task.Key)
	return err
}

func runWorkers(t *testing.T, pool *pgxpool.Pool, n int, handlers map[string]Handler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for range n {
		w := NewWorker(pool, cfg, handlers, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
		wg.Go(func() { _ = w.Run(ctx) })
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func count(t *testing.T, pool *pgxpool.Pool, sql string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), sql).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestEachTaskRunsOnceAcrossWorkers(t *testing.T) {
	pool := setup(t)
	scheduleN(t, pool, "job", 200)
	runWorkers(t, pool, 3, map[string]Handler{"job": recordRun})
	waitFor(t, "all tasks", func() bool { return count(t, pool, `SELECT count(*) FROM scheduled_tasks`) == 0 })
	if runs, distinct := count(t, pool, `SELECT count(*) FROM runs`), count(t, pool, `SELECT count(DISTINCT key) FROM runs`); runs != 200 || distinct != 200 {
		t.Fatalf("runs %d, distinct %d, want 200", runs, distinct)
	}
}

func TestFailingTaskRetriesThenParks(t *testing.T) {
	pool := setup(t)
	scheduleN(t, pool, "flaky", 1)
	scheduleN(t, pool, "broken", 1)
	var flakyCalls atomic.Int32
	runWorkers(t, pool, 1, map[string]Handler{
		"flaky": func(ctx context.Context, tx pgx.Tx, task Task) error {
			if err := recordRun(ctx, tx, task); err != nil {
				return err
			}
			if flakyCalls.Add(1) < 2 {
				return errors.New("transient")
			}
			return nil
		},
		"broken": func(context.Context, pgx.Tx, Task) error { return errors.New("always") },
	})
	waitFor(t, "flaky done and broken parked", func() bool {
		return count(t, pool, `SELECT count(*) FROM scheduled_tasks WHERE kind = 'flaky'`) == 0 &&
			count(t, pool, `SELECT count(*) FROM scheduled_tasks WHERE kind = 'broken' AND due_at = 'infinity' AND attempts = 3`) == 1
	})
	if n := count(t, pool, `SELECT count(*) FROM runs`); n != 1 {
		t.Fatalf("the failed attempt's write must roll back: %d runs", n)
	}
}

func TestConnectionLostMidHandlerRerunsTask(t *testing.T) {
	pool := setup(t)
	scheduleN(t, pool, "job", 1)
	var killed atomic.Bool
	runWorkers(t, pool, 1, map[string]Handler{"job": func(ctx context.Context, tx pgx.Tx, task Task) error {
		if err := recordRun(ctx, tx, task); err != nil {
			return err
		}
		if killed.CompareAndSwap(false, true) {
			_, _ = tx.Exec(ctx, `SELECT pg_terminate_backend(pg_backend_pid())`)
		}
		return nil
	}})
	waitFor(t, "task done", func() bool { return count(t, pool, `SELECT count(*) FROM scheduled_tasks`) == 0 })
	if n := count(t, pool, `SELECT count(*) FROM runs`); n != 1 {
		t.Fatalf("runs %d, want exactly the committed one", n)
	}
}

func TestHandlerCanRescheduleItsOwnKey(t *testing.T) {
	pool := setup(t)
	scheduleN(t, pool, "chain", 1)
	var calls atomic.Int32
	runWorkers(t, pool, 1, map[string]Handler{"chain": func(ctx context.Context, tx pgx.Tx, task Task) error {
		if calls.Add(1) < 3 {
			return Schedule(ctx, tx, task.Kind, task.Key, time.Now(), nil)
		}
		return nil
	}})
	waitFor(t, "chain of three", func() bool { return calls.Load() >= 3 && count(t, pool, `SELECT count(*) FROM scheduled_tasks`) == 0 })
}
