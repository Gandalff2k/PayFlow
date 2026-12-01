package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/disputes/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/scheduler"
)

const TaskDeadline = "dispute_deadline"

var ErrNotFound = errors.New("dispute not found")

const disputeColumns = `id, bank, case_id, payment_id, merchant_id, subscription_id, amount_minor, currency, fee_minor,
	reason, fraud, respond_by, status, funds, announced, evidence, response, resolution, version, created_at, updated_at`

func scanDispute(row pgx.Row) (domain.Dispute, error) {
	var (
		d        domain.Dispute
		currency string
		amount   int64
		fee      int64
		response []byte
	)
	err := row.Scan(&d.ID, &d.Bank, &d.CaseID, &d.PaymentID, &d.MerchantID, &d.SubscriptionID, &amount, &currency, &fee,
		&d.Reason, &d.Fraud, &d.RespondBy, &d.Status, &d.Funds, &d.Announced, &d.Evidence, &response, &d.Resolution,
		&d.Version, &d.CreatedAt, &d.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Dispute{}, ErrNotFound
	}
	if err != nil {
		return domain.Dispute{}, fmt.Errorf("scan dispute: %w", err)
	}
	cur, err := money.ParseCurrency(currency)
	if err != nil {
		return domain.Dispute{}, err
	}
	d.Amount, d.Fee = money.New(amount, cur), money.New(fee, cur)
	if len(response) > 0 {
		d.Response = &domain.Response{}
		if err := json.Unmarshal(response, d.Response); err != nil {
			return domain.Dispute{}, fmt.Errorf("decode response: %w", err)
		}
	}
	return d, nil
}

// lockDispute takes the deadline task row first and the dispute second, the order the scheduler
// uses when its deadline handler runs (P16).
func lockDispute(ctx context.Context, tx pgx.Tx, id uuid.UUID) (domain.Dispute, error) {
	if err := scheduler.Lock(ctx, tx, TaskDeadline, id.String()); err != nil {
		return domain.Dispute{}, err
	}
	d, err := scanDispute(tx.QueryRow(ctx, `SELECT `+disputeColumns+` FROM disputes WHERE id = $1 FOR UPDATE`, id))
	if err != nil {
		return domain.Dispute{}, err
	}
	return d, loadDone(ctx, tx, &d)
}

func loadDispute(ctx context.Context, q db.Querier, id uuid.UUID) (domain.Dispute, error) {
	d, err := scanDispute(q.QueryRow(ctx, `SELECT `+disputeColumns+` FROM disputes WHERE id = $1`, id))
	if err != nil {
		return domain.Dispute{}, err
	}
	return d, loadDone(ctx, q, &d)
}

func loadDone(ctx context.Context, q db.Querier, d *domain.Dispute) error {
	rows, err := q.Query(ctx, `SELECT step FROM saga_steps WHERE dispute_id = $1 AND status = 'done'`, d.ID)
	if err != nil {
		return fmt.Errorf("load steps: %w", err)
	}
	defer rows.Close()
	d.Done = map[domain.Step]bool{}
	for rows.Next() {
		var s domain.Step
		if err := rows.Scan(&s); err != nil {
			return fmt.Errorf("scan step: %w", err)
		}
		d.Done[s] = true
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("load steps: %w", err)
	}
	return nil
}

func insertDispute(ctx context.Context, tx pgx.Tx, d domain.Dispute) (bool, error) {
	tag, err := tx.Exec(ctx, `
		INSERT INTO disputes (id, bank, case_id, payment_id, amount_minor, currency, fee_minor, reason, fraud,
		                      respond_by, status, funds, version, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 1, $13, $13)
		ON CONFLICT (bank, case_id) DO NOTHING`,
		d.ID, d.Bank, d.CaseID, d.PaymentID, d.Amount.Minor, d.Amount.Currency.Code(), d.Fee.Minor, d.Reason, d.Fraud,
		d.RespondBy, d.Status, d.Funds, d.CreatedAt)
	if err != nil {
		return false, fmt.Errorf("insert dispute: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func saveDispute(ctx context.Context, tx pgx.Tx, d domain.Dispute) error {
	var response []byte
	if d.Response != nil {
		var err error
		if response, err = json.Marshal(d.Response); err != nil {
			return fmt.Errorf("encode response: %w", err)
		}
	}
	_, err := tx.Exec(ctx, `
		UPDATE disputes
		SET merchant_id = $2, subscription_id = $3, status = $4, funds = $5, announced = $6, evidence = $7,
		    response = $8, resolution = $9, version = version + 1, updated_at = now()
		WHERE id = $1`,
		d.ID, d.MerchantID, d.SubscriptionID, d.Status, d.Funds, d.Announced, nullJSON(d.Evidence), response, d.Resolution)
	if err != nil {
		return fmt.Errorf("save dispute %s: %w", d.ID, err)
	}
	return nil
}

func nullJSON(b json.RawMessage) any {
	if len(b) == 0 {
		return nil
	}
	return []byte(b)
}

func hasPendingStep(ctx context.Context, tx pgx.Tx, id uuid.UUID) (bool, error) {
	var pending bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM saga_steps WHERE dispute_id = $1 AND status = 'pending')`, id).Scan(&pending)
	if err != nil {
		return false, fmt.Errorf("pending steps: %w", err)
	}
	return pending, nil
}

func insertStep(ctx context.Context, tx pgx.Tx, id uuid.UUID, step domain.Step) error {
	_, err := tx.Exec(ctx, `INSERT INTO saga_steps (dispute_id, step, status) VALUES ($1, $2, 'pending')`, id, step)
	if err != nil {
		return fmt.Errorf("insert step %s: %w", step, err)
	}
	return nil
}

type claimedStep struct {
	DisputeID uuid.UUID
	Step      domain.Step
	Attempts  int
}

// claimSteps leases due steps and commits, so the calls run with no transaction open (P14).
func claimSteps(ctx context.Context, tx pgx.Tx, limit int, lease time.Duration) ([]claimedStep, error) {
	rows, err := tx.Query(ctx, `
		UPDATE saga_steps s
		SET attempts = s.attempts + 1, lease_until = now() + $2 * interval '1 millisecond'
		FROM (
			SELECT dispute_id, step FROM saga_steps
			WHERE status = 'pending' AND lease_until <= now()
			ORDER BY lease_until
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		) due
		WHERE s.dispute_id = due.dispute_id AND s.step = due.step
		RETURNING s.dispute_id, s.step, s.attempts`, limit, lease.Milliseconds())
	if err != nil {
		return nil, fmt.Errorf("claim steps: %w", err)
	}
	defer rows.Close()
	var out []claimedStep
	for rows.Next() {
		var c claimedStep
		if err := rows.Scan(&c.DisputeID, &c.Step, &c.Attempts); err != nil {
			return nil, fmt.Errorf("scan step: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim steps: %w", err)
	}
	return out, nil
}

// stepStillOurs locks the step row and reports whether this worker's claim is still the latest
// (P15): a step whose lease ran out may have been claimed again by another replica.
func stepStillOurs(ctx context.Context, tx pgx.Tx, c claimedStep) (bool, error) {
	var (
		status   string
		attempts int
	)
	err := tx.QueryRow(ctx, `SELECT status, attempts FROM saga_steps WHERE dispute_id = $1 AND step = $2 FOR UPDATE`,
		c.DisputeID, c.Step).Scan(&status, &attempts)
	if err != nil {
		return false, fmt.Errorf("lock step: %w", err)
	}
	return status == "pending" && attempts == c.Attempts, nil
}

func finishStep(ctx context.Context, tx pgx.Tx, c claimedStep) error {
	_, err := tx.Exec(ctx, `UPDATE saga_steps SET status = 'done', done_at = now(), last_error = '' WHERE dispute_id = $1 AND step = $2`,
		c.DisputeID, c.Step)
	if err != nil {
		return fmt.Errorf("finish step: %w", err)
	}
	return nil
}

// retryStep releases the lease early with backoff, if the claim is still ours.
func retryStep(ctx context.Context, q db.Querier, c claimedStep, after time.Duration, cause error) error {
	_, err := q.Exec(ctx, `
		UPDATE saga_steps SET lease_until = now() + $4 * interval '1 millisecond', last_error = $5
		WHERE dispute_id = $1 AND step = $2 AND attempts = $3 AND status = 'pending'`,
		c.DisputeID, c.Step, c.Attempts, after.Milliseconds(), truncate(cause.Error(), 500))
	if err != nil {
		return fmt.Errorf("retry step: %w", err)
	}
	return nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

type StepView struct {
	Step      domain.Step `json:"step"`
	Status    string      `json:"status"`
	Attempts  int         `json:"attempts"`
	LastError string      `json:"last_error,omitempty"`
	CreatedAt time.Time   `json:"created_at"`
	DoneAt    *time.Time  `json:"done_at,omitempty"`
}

func listSteps(ctx context.Context, q db.Querier, id uuid.UUID) ([]StepView, error) {
	rows, err := q.Query(ctx, `
		SELECT step, status, attempts, last_error, created_at, done_at
		FROM saga_steps WHERE dispute_id = $1 ORDER BY created_at, step`, id)
	if err != nil {
		return nil, fmt.Errorf("list steps: %w", err)
	}
	defer rows.Close()
	out := []StepView{}
	for rows.Next() {
		var s StepView
		if err := rows.Scan(&s.Step, &s.Status, &s.Attempts, &s.LastError, &s.CreatedAt, &s.DoneAt); err != nil {
			return nil, fmt.Errorf("scan step: %w", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list steps: %w", err)
	}
	return out, nil
}
