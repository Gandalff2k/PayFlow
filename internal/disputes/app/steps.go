package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/Gandalff2k/PayFlow/internal/disputes/clients"
	"github.com/Gandalff2k/PayFlow/internal/disputes/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/tracing"
)

const callTimeout = 2 * time.Second

// RunSteps claims due steps, runs their calls with no transaction open, and records each result
// only if the claim is still this worker's.
func (s *Service) RunSteps(ctx context.Context) error {
	for {
		n, err := s.StepRound(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			s.log.WarnContext(ctx, "saga step round failed", slog.Any("error", err))
		}
		if err == nil && n == s.cfg.StepBatch {
			continue
		}
		s.updateOldest(ctx)
		t := time.NewTimer(s.cfg.PollInterval / 4)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func (s *Service) StepRound(ctx context.Context) (int, error) {
	var claimed []claimedStep
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		claimed, err = claimSteps(ctx, tx, s.cfg.StepBatch, s.cfg.StepLease)
		return err
	})
	if err != nil {
		return 0, err
	}
	// A dispute has at most one pending step, so claimed steps never share a dispute. Run side by
	// side, the batch takes about one call timeout and fits in its lease; one after another, a
	// batch of slow calls would outlast it and another replica would run them again.
	var wg sync.WaitGroup
	for _, c := range claimed {
		wg.Go(func() { s.runStep(ctx, c) })
	}
	wg.Wait()
	return len(claimed), nil
}

// stepResult is what a step's call produced; record turns it into a saga input.
type stepResult struct {
	apply transition
}

func (s *Service) runStep(ctx context.Context, c claimedStep) {
	ctx, span := tracing.StartRoot(ctx, "step "+string(c.Step), attribute.String("payflow.dispute.id", c.DisputeID.String()))
	defer span.End()
	log := s.log.With(slog.String("dispute_id", c.DisputeID.String()), slog.String("step", string(c.Step)), slog.Int("attempt", c.Attempts))
	d, err := loadDispute(ctx, s.pool, c.DisputeID)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		log.ErrorContext(ctx, "load dispute for step", slog.Any("error", err))
		return
	}
	start := time.Now()
	result, err := s.call(ctx, d, c.Step)
	s.duration.WithLabelValues(string(c.Step)).Observe(time.Since(start).Seconds())
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		s.steps.WithLabelValues(string(c.Step), "retry").Inc()
		backoff := min(s.cfg.BaseBackoff<<min(c.Attempts-1, 16), s.cfg.MaxBackoff)
		log.WarnContext(ctx, "saga step failed, retrying", slog.Duration("retry_in", backoff), slog.Any("error", err))
		if rerr := retryStep(context.WithoutCancel(ctx), s.pool, c, backoff, err); rerr != nil {
			log.ErrorContext(ctx, "reschedule step", slog.Any("error", rerr))
		}
		return
	}
	var fx afterCommit
	err = db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		locked, lockErr := lockDispute(ctx, tx, c.DisputeID)
		if lockErr != nil {
			return lockErr
		}
		ours, ownErr := stepStillOurs(ctx, tx, c)
		if ownErr != nil {
			return ownErr
		}
		if !ours {
			return errNotOurs
		}
		if finishErr := finishStep(ctx, tx, c); finishErr != nil {
			return finishErr
		}
		_, changeErr := s.change(ctx, tx, &fx, locked, result.apply, fmt.Sprintf("step:%s:%s", c.DisputeID, c.Step))
		return changeErr
	})
	switch {
	case errors.Is(err, errNotOurs):
		s.steps.WithLabelValues(string(c.Step), "stale").Inc()
		log.WarnContext(ctx, "saga step result dropped: the lease was taken over")
	case err != nil:
		span.SetStatus(codes.Error, err.Error())
		s.steps.WithLabelValues(string(c.Step), "retry").Inc()
		log.ErrorContext(ctx, "record saga step", slog.Any("error", err))
	default:
		fx.run()
		s.steps.WithLabelValues(string(c.Step), "done").Inc()
	}
}

var errNotOurs = errors.New("step claim taken over")

// call runs the step's outbound call. Ledger and bank calls are idempotent on the other side, so
// a repeat after a lost answer is safe.
func (s *Service) call(ctx context.Context, d domain.Dispute, step domain.Step) (stepResult, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	plain := stepResult{apply: func(d domain.Dispute) (domain.Dispute, []domain.Event, error) { return domain.StepDone(d, step) }}
	switch step {
	case domain.StepCollect:
		return s.collect(ctx, d)
	case domain.StepFreeze:
		return plain, s.ledger.Freeze(ctx, d.ID, d.PaymentID, d.MerchantID, d.Amount)
	case domain.StepSubmit:
		if d.Response == nil {
			return stepResult{}, fmt.Errorf("submit without a response")
		}
		err := s.bank.Respond(ctx, d.Bank, d.CaseID, d.Response.Action, d.Response.Evidence)
		if errors.Is(err, clients.ErrTooLate) {
			err = nil // the bank's own notice decides the outcome
		}
		return plain, err
	case domain.StepRelease:
		return plain, s.ledger.Release(ctx, d.ID)
	case domain.StepDebit:
		return plain, s.ledger.Debit(ctx, d.ID, d.Bank, d.CaseID, d.Fee)
	}
	return stepResult{}, fmt.Errorf("unknown step %q", step)
}

func (s *Service) collect(ctx context.Context, d domain.Dispute) (stepResult, error) {
	p, err := s.payments.Get(ctx, d.PaymentID)
	if errors.Is(err, clients.ErrNotFound) {
		return stepResult{apply: func(d domain.Dispute) (domain.Dispute, []domain.Event, error) {
			d, e := domain.Unmatched(d)
			return d, e, nil
		}}, nil
	}
	if err != nil {
		return stepResult{}, err
	}
	evidence := map[string]json.RawMessage{"payment": p.Snapshot}
	if p.SubscriptionID != nil {
		sub, subErr := s.billing.Subscription(ctx, p.MerchantID, *p.SubscriptionID)
		if subErr != nil && !errors.Is(subErr, clients.ErrNotFound) {
			return stepResult{}, subErr
		}
		if subErr == nil {
			evidence["subscription"] = sub
		}
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		return stepResult{}, fmt.Errorf("encode evidence: %w", err)
	}
	payment := domain.Payment{MerchantID: p.MerchantID, SubscriptionID: p.SubscriptionID}
	return stepResult{apply: func(d domain.Dispute) (domain.Dispute, []domain.Event, error) {
		d, e := domain.Collected(d, payment, raw)
		return d, e, nil
	}}, nil
}

func (s *Service) updateOldest(ctx context.Context) {
	var secs float64
	err := s.pool.QueryRow(ctx, `
		SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
		FROM saga_steps WHERE status = 'pending'`).Scan(&secs)
	if err == nil {
		s.oldest.Set(secs)
	}
}
