package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
)

type RecoveryConfig struct {
	PollInterval time.Duration
	BatchSize    int
	// Lease must exceed the bank timeout: a row whose lease ran out is claimed again, possibly
	// while the first call is still running.
	Lease time.Duration
}

const maxResendBackoff = time.Minute

// Recovery works bank_checks rows that came due: inquires about attempts whose answer is
// unknown, reverses them when the inquiries run out, and re-sends refunds. The claim is committed
// before the bank call, so no transaction is open while a bank is slow; the result is written only
// while the row's claim is still this worker's.
type Recovery struct {
	svc *Service
	cfg RecoveryConfig
	log *slog.Logger

	inquiries *prometheus.CounterVec
	reversals *prometheus.CounterVec
	resends   *prometheus.CounterVec
	oldest    *prometheus.GaugeVec
}

func (s *Service) NewRecovery(cfg RecoveryConfig, log *slog.Logger, reg prometheus.Registerer) *Recovery {
	r := &Recovery{
		svc: s, cfg: cfg, log: log,
		inquiries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payments_inquiries_total", Help: "Inquiries about attempts with an unknown outcome, by bank and result.",
		}, []string{"bank", "result"}),
		reversals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payments_reversals_total", Help: "Reversals sent after the last inquiry, by bank and result.",
		}, []string{"bank", "result"}),
		resends: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payments_refund_resends_total", Help: "Refunds sent again after a lost answer, by bank and result.",
		}, []string{"bank", "result"}),
		oldest: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "payments_bank_checks_oldest_seconds", Help: "How long the oldest due bank check of each action has waited.",
		}, []string{"action"}),
	}
	reg.MustRegister(r.inquiries, r.reversals, r.resends, r.oldest)
	return r
}

type check struct {
	operationID uuid.UUID
	paymentID   uuid.UUID
	operation   string
	action      string
	bank        string
	claims      int
	retries     int
}

func (r *Recovery) Run(ctx context.Context) error {
	for {
		batch, err := r.claim(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			r.log.WarnContext(ctx, "claim bank checks failed", slog.Any("error", err))
		}
		var wg sync.WaitGroup
		for _, c := range batch {
			// Detached: a bank call in flight at shutdown still records its result.
			wg.Go(func() { r.work(context.WithoutCancel(ctx), c) })
		}
		wg.Wait()
		if len(batch) == r.cfg.BatchSize {
			continue
		}
		r.updateLag(ctx)
		t := time.NewTimer(r.cfg.PollInterval)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func (r *Recovery) claim(ctx context.Context) ([]check, error) {
	rows, err := r.svc.pool.Query(ctx, `
		WITH due AS (
			SELECT operation_id FROM bank_checks
			WHERE due_at <= now() AND (locked_until IS NULL OR locked_until < now())
			ORDER BY due_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE bank_checks c
		SET locked_until = now() + $2 * interval '1 millisecond', claims = c.claims + 1, updated_at = now()
		FROM due
		WHERE c.operation_id = due.operation_id
		RETURNING c.operation_id, c.payment_id, c.operation, c.action, c.bank, c.claims, c.retries`,
		r.cfg.BatchSize, r.cfg.Lease.Milliseconds())
	if err != nil {
		return nil, fmt.Errorf("claim bank checks: %w", err)
	}
	defer rows.Close()
	var out []check
	for rows.Next() {
		var c check
		if err := rows.Scan(&c.operationID, &c.paymentID, &c.operation, &c.action, &c.bank, &c.claims, &c.retries); err != nil {
			return nil, fmt.Errorf("scan bank check: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (r *Recovery) work(ctx context.Context, c check) {
	// Past the lease the row may belong to another worker, whose writes win; ours would be refused.
	ctx, cancel := context.WithTimeout(logging.WithCorrelationID(ctx, c.paymentID.String()), r.cfg.Lease)
	defer cancel()
	log := r.log.With(slog.String("payment_id", c.paymentID.String()), slog.String("operation_id", c.operationID.String()),
		slog.String("action", c.action), slog.String("bank", c.bank))
	b, ok := r.svc.banks[c.bank]
	if !ok {
		// Retrying cannot help until the bank is configured again; parked, it stops being claimed.
		log.ErrorContext(ctx, "bank check for a bank not in BANKS; parked for an operator")
		if err := r.park(ctx, c); err != nil {
			log.ErrorContext(ctx, "park bank check failed", slog.Any("error", err))
		}
		return
	}
	var err error
	switch {
	case c.operation == operationCharge && c.action == actionInquire:
		err = r.inquire(ctx, b, c)
	case c.operation == operationCharge && c.action == actionReverse:
		err = r.reverse(ctx, b, c)
	case c.operation == operationRefund:
		err = r.resend(ctx, c)
	default:
		err = fmt.Errorf("unknown bank check %s/%s", c.operation, c.action)
	}
	if err != nil {
		log.ErrorContext(ctx, "bank check failed; the lease will expire and it runs again", slog.Any("error", err))
	}
}

func (r *Recovery) inquire(ctx context.Context, b Bank, c check) error {
	result, err := b.Inquire(ctx, c.operationID)
	status := string(result.Status)
	if err != nil {
		status = "error"
	}
	r.inquiries.WithLabelValues(c.bank, status).Inc()
	return r.apply(ctx, c, func(p domain.Payment) domain.Command {
		if err == nil {
			switch result.Status {
			case bank.InquiryApproved:
				return domain.RecordApproval{AttemptID: c.operationID, BankRef: result.BankRef, Pricing: r.svc.cfg.Pricing}
			case bank.InquiryDeclined:
				return domain.RecordDecline{AttemptID: c.operationID, Code: result.DeclineCode}
			case bank.InquiryPending, bank.InquiryReversed, bank.InquiryNotFound:
			}
		}
		last := p.Attempt().Inquiries+1 >= len(r.svc.cfg.InquirySchedule)
		return domain.RecordInquiry{AttemptID: c.operationID, Result: status, Reverse: last}
	})
}

func (r *Recovery) reverse(ctx context.Context, b Bank, c check) error {
	if err := b.Reverse(ctx, c.operationID); err != nil {
		r.reversals.WithLabelValues(c.bank, "error").Inc()
		return r.retryLater(ctx, c, err)
	}
	r.reversals.WithLabelValues(c.bank, "reversed").Inc()
	return r.apply(ctx, c, func(domain.Payment) domain.Command {
		return domain.RecordReversal{AttemptID: c.operationID}
	})
}

func (r *Recovery) resend(ctx context.Context, c check) error {
	snap, err := loadSnapshot(ctx, r.svc.pool, c.paymentID)
	if err != nil {
		return err
	}
	refund, ok := snap.payment.Refund(c.operationID)
	if !ok || refund.Status != domain.RefundStatusPending {
		return r.drop(ctx, c)
	}
	cmd, err := r.svc.refundAttempt(ctx, snap.payment, refund)
	if errors.Is(err, errRefundUnknown) {
		r.resends.WithLabelValues(c.bank, "unknown").Inc()
		return r.retryLater(ctx, c, err)
	}
	if err != nil {
		return err
	}
	r.resends.WithLabelValues(c.bank, "answered").Inc()
	return r.apply(ctx, c, func(domain.Payment) domain.Command { return cmd })
}

var errClaimLost = errors.New("bank check claimed by another worker")

// apply records the command only while the row's claim is still ours. A command the payment no
// longer accepts (someone else recorded the outcome) drops the row.
func (r *Recovery) apply(ctx context.Context, c check, build func(domain.Payment) domain.Command) error {
	for range 2 {
		err := db.InTx(ctx, r.svc.pool, func(tx pgx.Tx) error {
			if err := r.ownClaim(ctx, tx, c); err != nil {
				return err
			}
			_, err := r.svc.applyCommand(ctx, tx, c.paymentID, build)
			if errors.Is(err, domain.ErrInvalidTransition) {
				return deleteCheck(ctx, tx, c.operationID)
			}
			return err
		})
		switch {
		case errors.Is(err, eventstore.ErrVersionConflict):
			continue
		case errors.Is(err, errClaimLost):
			return nil
		default:
			return err
		}
	}
	return nil
}

// retryLater pushes a reversal or refund re-send back with backoff; no event changes. The backoff
// counts this step's retries, not the row's claims, which include the inquiries before a reversal.
func (r *Recovery) retryLater(ctx context.Context, c check, cause error) error {
	backoff := retryBackoff(c.retries)
	r.log.WarnContext(ctx, "bank check will be retried", slog.String("operation_id", c.operationID.String()),
		slog.Duration("retry_in", backoff), slog.Any("error", cause))
	err := db.InTx(ctx, r.svc.pool, func(tx pgx.Tx) error {
		if err := r.ownClaim(ctx, tx, c); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			UPDATE bank_checks
			SET retries = retries + 1, due_at = now() + $2 * interval '1 millisecond', locked_until = NULL, updated_at = now()
			WHERE operation_id = $1`, c.operationID, backoff.Milliseconds())
		if err != nil {
			return fmt.Errorf("retry bank check %s: %w", c.operationID, err)
		}
		return nil
	})
	if errors.Is(err, errClaimLost) {
		return nil
	}
	return err
}

// retryBackoff is 1s, 2s, 4s, … capped at maxResendBackoff.
func retryBackoff(retries int) time.Duration {
	return min(time.Second<<min(retries, 10), maxResendBackoff)
}

func (r *Recovery) drop(ctx context.Context, c check) error {
	err := db.InTx(ctx, r.svc.pool, func(tx pgx.Tx) error {
		if err := r.ownClaim(ctx, tx, c); err != nil {
			return err
		}
		return deleteCheck(ctx, tx, c.operationID)
	})
	if errors.Is(err, errClaimLost) {
		return nil
	}
	return err
}

// park sets due_at to infinity: the row stays visible to an operator and is never claimed again.
func (r *Recovery) park(ctx context.Context, c check) error {
	err := db.InTx(ctx, r.svc.pool, func(tx pgx.Tx) error {
		if err := r.ownClaim(ctx, tx, c); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE bank_checks SET due_at = 'infinity', locked_until = NULL, updated_at = now() WHERE operation_id = $1`, c.operationID)
		if err != nil {
			return fmt.Errorf("park bank check %s: %w", c.operationID, err)
		}
		return nil
	})
	if errors.Is(err, errClaimLost) {
		return nil
	}
	return err
}

func (r *Recovery) ownClaim(ctx context.Context, tx pgx.Tx, c check) error {
	var claims int
	err := tx.QueryRow(ctx, `SELECT claims FROM bank_checks WHERE operation_id = $1 FOR UPDATE`, c.operationID).Scan(&claims)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && claims != c.claims) {
		return errClaimLost
	}
	if err != nil {
		return fmt.Errorf("lock bank check %s: %w", c.operationID, err)
	}
	return nil
}

func (r *Recovery) updateLag(ctx context.Context) {
	rows, err := r.svc.pool.Query(ctx, `
		SELECT action, extract(epoch FROM now() - min(due_at))::float8
		FROM bank_checks WHERE due_at <= now() GROUP BY action`)
	if err != nil {
		return
	}
	defer rows.Close()
	r.oldest.Reset()
	for rows.Next() {
		var (
			action string
			secs   float64
		)
		if rows.Scan(&action, &secs) == nil {
			r.oldest.WithLabelValues(action).Set(secs)
		}
	}
}
