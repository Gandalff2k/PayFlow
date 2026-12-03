package app

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
)

const (
	actionInquire = "inquire"
	actionReverse = "reverse"
	actionResend  = "resend"

	operationCharge = "charge"
	operationRefund = "refund"
)

// syncChecks keeps bank_checks equal to what the events say is still unknown, in the transaction
// that appends them. Whoever writes the events (a request, a takeover, the recovery worker), the
// rows follow.
func (s *Service) syncChecks(ctx context.Context, tx pgx.Tx, p domain.Payment, appended []eventstore.Record) error {
	for _, r := range appended {
		var err error
		switch e := r.Event.(type) {
		case domain.AttemptStarted:
			// Crash guard: the request's detached context ends with the lease, so a row still
			// here after it means nobody is left to record the answer.
			err = insertCheck(ctx, tx, e.AttemptID, p.ID, operationCharge, actionInquire, e.Bank, s.cfg.IdempotencyLease)
		case domain.AttemptTimedOut:
			err = moveCheck(ctx, tx, e.AttemptID, actionInquire, s.cfg.InquirySchedule[0])
		case domain.InquiryInconclusive:
			if e.Number < len(s.cfg.InquirySchedule) {
				err = moveCheck(ctx, tx, e.AttemptID, actionInquire, s.cfg.InquirySchedule[e.Number])
			}
		case domain.ReversalStarted:
			err = moveCheck(ctx, tx, e.AttemptID, actionReverse, 0)
		case domain.AttemptApproved:
			err = deleteCheck(ctx, tx, e.AttemptID)
		case domain.AttemptDeclined:
			err = deleteCheck(ctx, tx, e.AttemptID)
		case domain.AttemptReversed:
			err = deleteCheck(ctx, tx, e.AttemptID)
		case domain.RefundStarted:
			approved, ok := p.ApprovedAttempt()
			if !ok {
				return fmt.Errorf("refund %s of payment %s without an approved attempt", e.RefundID, p.ID)
			}
			err = insertCheck(ctx, tx, e.RefundID, p.ID, operationRefund, actionResend, approved.Bank, s.cfg.IdempotencyLease)
		case domain.RefundCompleted:
			err = deleteCheck(ctx, tx, e.RefundID)
		case domain.RefundFailed:
			err = deleteCheck(ctx, tx, e.RefundID)
		case domain.AuthenticationRequired:
			if _, err = tx.Exec(ctx, `INSERT INTO auth_checks (payment_id, due_at) VALUES ($1, $2)`, p.ID, e.ExpiresAt); err != nil {
				err = fmt.Errorf("insert auth check %s: %w", p.ID, err)
			}
		case domain.AuthenticationCompleted:
			if _, err = tx.Exec(ctx, `DELETE FROM auth_checks WHERE payment_id = $1`, p.ID); err != nil {
				err = fmt.Errorf("delete auth check %s: %w", p.ID, err)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// resendLater is for a refund whose answer was lost: no event changes, only the row's due time.
func (s *Service) resendLater(ctx context.Context, tx pgx.Tx, refundID uuid.UUID, after time.Duration) error {
	return moveCheck(ctx, tx, refundID, actionResend, after)
}

func insertCheck(ctx context.Context, tx pgx.Tx, id, paymentID uuid.UUID, operation, action, bankName string, after time.Duration) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO bank_checks (operation_id, payment_id, operation, action, bank, due_at)
		VALUES ($1, $2, $3, $4, $5, now() + $6 * interval '1 millisecond')`,
		id, paymentID, operation, action, bankName, after.Milliseconds())
	if err != nil {
		return fmt.Errorf("insert bank check %s: %w", id, err)
	}
	return nil
}

// moveCheck starts the row's next step: due after the delay, lease released, retry count reset.
func moveCheck(ctx context.Context, tx pgx.Tx, id uuid.UUID, action string, after time.Duration) error {
	_, err := tx.Exec(ctx, `
		UPDATE bank_checks
		SET action = $2, due_at = now() + $3 * interval '1 millisecond', locked_until = NULL, retries = 0, updated_at = now()
		WHERE operation_id = $1`,
		id, action, after.Milliseconds())
	if err != nil {
		return fmt.Errorf("move bank check %s: %w", id, err)
	}
	return nil
}

func deleteCheck(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	if _, err := tx.Exec(ctx, `DELETE FROM bank_checks WHERE operation_id = $1`, id); err != nil {
		return fmt.Errorf("delete bank check %s: %w", id, err)
	}
	return nil
}
