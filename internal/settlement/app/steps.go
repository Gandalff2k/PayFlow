package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/tracing"
)

const (
	StepFetch     = "fetch"
	StepBook      = "book"
	StepRelease   = "release"
	StepPayoutRun = "payout_run"
	StepPayout    = "payout"
)

type claimed struct {
	Kind     string
	Key      string
	Attempts int
}

// outcome says what recording a step's result does to the step: it is done, or due again at
// once for its next call (a payout moves one call at a time).
type outcome int

const (
	finished outcome = iota
	again
)

var errNotOurs = errors.New("step claim taken over")

// RunSteps claims due steps, runs their calls with no transaction open, and records each result
// only if the claim is still this worker's (P15).
func (s *Service) RunSteps(ctx context.Context) error {
	for {
		n, err := s.StepRound(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			s.log.WarnContext(ctx, "step round failed", slog.Any("error", err))
		}
		if err == nil && n == s.cfg.StepBatch {
			continue
		}
		s.updateGauges(ctx)
		t := time.NewTimer(s.cfg.PollInterval)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func (s *Service) StepRound(ctx context.Context) (int, error) {
	var steps []claimed
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		steps, err = claimSteps(ctx, tx, s.cfg.StepBatch, s.cfg.StepLease, s.cfg.FetchLease)
		return err
	})
	if err != nil {
		return 0, err
	}
	// Claimed steps are distinct rows; run side by side, a batch takes about one call and fits in
	// its lease.
	var wg sync.WaitGroup
	for _, c := range steps {
		wg.Go(func() { s.runStep(ctx, c) })
	}
	wg.Wait()
	return len(steps), nil
}

func (s *Service) runStep(ctx context.Context, c claimed) {
	ctx, span := tracing.StartRoot(ctx, "step "+c.Kind, attribute.String("payflow.step.key", c.Key))
	defer span.End()
	log := s.log.With(slog.String("kind", c.Kind), slog.String("key", c.Key), slog.Int("attempt", c.Attempts))
	var err error
	switch c.Kind {
	case StepFetch:
		err = s.fetch(ctx, c)
	case StepBook:
		err = s.book(ctx, c)
	case StepRelease:
		err = s.release(ctx, c)
	case StepPayoutRun:
		err = s.listPayouts(ctx, c)
	case StepPayout:
		err = s.payout(ctx, c)
	default:
		err = fmt.Errorf("unknown step kind %q", c.Kind)
	}
	switch {
	case err == nil:
		s.steps.WithLabelValues(c.Kind, "done").Inc()
	case errors.Is(err, errNotOurs):
		s.steps.WithLabelValues(c.Kind, "stale").Inc()
		log.WarnContext(ctx, "step result dropped: the lease was taken over")
	default:
		span.SetStatus(codes.Error, err.Error())
		s.steps.WithLabelValues(c.Kind, "retry").Inc()
		backoff := min(s.cfg.BaseBackoff<<min(c.Attempts-1, 16), s.cfg.MaxBackoff)
		log.WarnContext(ctx, "step failed, retrying", slog.Duration("retry_in", backoff), slog.Any("error", err))
		if rerr := retryStep(context.WithoutCancel(ctx), s.pool, c, backoff, err); rerr != nil {
			log.ErrorContext(ctx, "reschedule step", slog.Any("error", rerr))
		}
	}
}

// record applies a step's result in one transaction with the step row, if the claim is still
// ours. Metric updates in fx run after the commit.
func (s *Service) record(ctx context.Context, c claimed, fn func(tx pgx.Tx, fx *afterCommit) (outcome, error)) error {
	var fx afterCommit
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		ours, err := stepStillOurs(ctx, tx, c)
		if err != nil {
			return err
		}
		if !ours {
			return errNotOurs
		}
		o, err := fn(tx, &fx)
		if err != nil {
			return err
		}
		if o == again {
			_, err = tx.Exec(ctx, `UPDATE steps SET attempts = 0, lease_until = now(), last_error = '' WHERE kind = $1 AND key = $2`, c.Kind, c.Key)
		} else {
			_, err = tx.Exec(ctx, `UPDATE steps SET status = 'done', done_at = now(), last_error = '' WHERE kind = $1 AND key = $2`, c.Kind, c.Key)
		}
		if err != nil {
			return fmt.Errorf("update step: %w", err)
		}
		return nil
	})
	if err == nil {
		fx.run()
	}
	return err
}

func (s *Service) callCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.cfg.CallTimeout)
}

func insertStep(ctx context.Context, tx pgx.Tx, kind, key string) error {
	if _, err := tx.Exec(ctx, `INSERT INTO steps (kind, key, status) VALUES ($1, $2, 'pending') ON CONFLICT DO NOTHING`, kind, key); err != nil {
		return fmt.Errorf("insert step %s/%s: %w", kind, key, err)
	}
	return nil
}

// claimSteps leases due steps. A fetch streams a whole file, so it gets a longer lease.
func claimSteps(ctx context.Context, tx pgx.Tx, limit int, lease, fetchLease time.Duration) ([]claimed, error) {
	rows, err := tx.Query(ctx, `
		UPDATE steps s
		SET attempts = s.attempts + 1,
		    lease_until = now() + CASE WHEN s.kind = $4 THEN $3::bigint ELSE $2::bigint END * interval '1 millisecond'
		FROM (
			SELECT kind, key FROM steps
			WHERE status = 'pending' AND lease_until <= now()
			ORDER BY lease_until
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		) due
		WHERE s.kind = due.kind AND s.key = due.key
		RETURNING s.kind, s.key, s.attempts`, limit, lease.Milliseconds(), fetchLease.Milliseconds(), StepFetch)
	if err != nil {
		return nil, fmt.Errorf("claim steps: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[claimed])
	if err != nil {
		return nil, fmt.Errorf("claim steps: %w", err)
	}
	return out, nil
}

func stepStillOurs(ctx context.Context, tx pgx.Tx, c claimed) (bool, error) {
	var (
		status   string
		attempts int
	)
	err := tx.QueryRow(ctx, `SELECT status, attempts FROM steps WHERE kind = $1 AND key = $2 FOR UPDATE`, c.Kind, c.Key).Scan(&status, &attempts)
	if err != nil {
		return false, fmt.Errorf("lock step: %w", err)
	}
	return status == "pending" && attempts == c.Attempts, nil
}

func retryStep(ctx context.Context, q db.Querier, c claimed, after time.Duration, cause error) error {
	msg := cause.Error()
	if len(msg) > 500 {
		msg = msg[:500]
	}
	_, err := q.Exec(ctx, `
		UPDATE steps SET lease_until = now() + $4 * interval '1 millisecond', last_error = $5
		WHERE kind = $1 AND key = $2 AND attempts = $3 AND status = 'pending'`,
		c.Kind, c.Key, c.Attempts, after.Milliseconds(), msg)
	if err != nil {
		return fmt.Errorf("retry step: %w", err)
	}
	return nil
}

func (s *Service) updateGauges(ctx context.Context) {
	var secs float64
	if err := s.pool.QueryRow(ctx, `
		SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
		FROM steps WHERE status = 'pending'`).Scan(&secs); err == nil {
		s.oldest.Set(secs)
	}
	rows, err := s.pool.Query(ctx, `SELECT bank, count(*) FROM discrepancies WHERE status = 'open' GROUP BY bank`)
	if err != nil {
		return
	}
	defer rows.Close()
	open := map[string]float64{}
	for rows.Next() {
		var (
			bank string
			n    int64
		)
		if rows.Scan(&bank, &n) == nil {
			open[bank] = float64(n)
		}
	}
	for _, bank := range s.cfg.Banks {
		s.openGauge.WithLabelValues(bank).Set(open[bank])
	}
}
