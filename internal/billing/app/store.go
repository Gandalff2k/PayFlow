package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/billing/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

var errNotFound = errors.New("not found")

type Plan struct {
	ID            uuid.UUID       `json:"id"`
	MerchantID    string          `json:"merchant_id"`
	Name          string          `json:"name"`
	Amount        money.Amount    `json:"amount"`
	Interval      domain.Interval `json:"interval"`
	IntervalCount int             `json:"interval_count"`
	CreatedAt     time.Time       `json:"created_at"`
}

const planColumns = `id, merchant_id, name, amount_minor, currency, interval, interval_count, created_at`

func scanPlan(row pgx.Row) (Plan, error) {
	var (
		p        Plan
		minor    int64
		currency string
	)
	if err := row.Scan(&p.ID, &p.MerchantID, &p.Name, &minor, &currency, &p.Interval, &p.IntervalCount, &p.CreatedAt); err != nil {
		return Plan{}, err
	}
	cur, err := money.ParseCurrency(currency)
	if err != nil {
		return Plan{}, err
	}
	p.Amount, p.CreatedAt = money.New(minor, cur), p.CreatedAt.UTC()
	return p, nil
}

func insertPlan(ctx context.Context, tx pgx.Tx, p Plan) (Plan, error) {
	return scanPlan(tx.QueryRow(ctx, `
		INSERT INTO plans (id, merchant_id, name, amount_minor, currency, interval, interval_count)
		VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING `+planColumns,
		p.ID, p.MerchantID, p.Name, p.Amount.Minor, p.Amount.Currency.Code(), p.Interval, p.IntervalCount))
}

func getPlan(ctx context.Context, q db.Querier, merchantID string, id uuid.UUID) (Plan, error) {
	p, err := scanPlan(q.QueryRow(ctx, `SELECT `+planColumns+` FROM plans WHERE id = $1 AND merchant_id = $2`, id, merchantID))
	if errors.Is(err, pgx.ErrNoRows) {
		return Plan{}, errNotFound
	}
	return p, err
}

func listPlans(ctx context.Context, q db.Querier, merchantID string) ([]Plan, error) {
	rows, err := q.Query(ctx, `SELECT `+planColumns+` FROM plans WHERE merchant_id = $1 ORDER BY id DESC LIMIT 200`, merchantID)
	if err != nil {
		return nil, fmt.Errorf("list plans: %w", err)
	}
	defer rows.Close()
	out := []Plan{}
	for rows.Next() {
		p, err := scanPlan(rows)
		if err != nil {
			return nil, fmt.Errorf("scan plan: %w", err)
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

type subscriptionRow struct {
	domain.Subscription
	CreatedAt     time.Time
	UpdatedAt     time.Time
	NextRenewalAt *time.Time
}

const subscriptionSelect = `
	SELECT s.id, s.merchant_id, s.plan_id, s.customer_ref, s.card_token, p.amount_minor, p.currency,
	       p.interval, p.interval_count, s.status, s.anchor_at, s.paid_periods, coalesce(s.end_reason, ''),
	       s.retry_strategy, s.version, s.created_at, s.updated_at,
	       (SELECT t.due_at FROM scheduled_tasks t WHERE t.kind = 'renewal' AND t.key = s.id::text AND t.due_at < 'infinity')
	FROM subscriptions s JOIN plans p ON p.id = s.plan_id`

func scanSubscription(row pgx.Row) (subscriptionRow, error) {
	var (
		s        subscriptionRow
		minor    int64
		currency string
	)
	err := row.Scan(&s.ID, &s.MerchantID, &s.PlanID, &s.CustomerRef, &s.CardToken, &minor, &currency,
		&s.Interval, &s.IntervalCount, &s.Status, &s.AnchorAt, &s.PaidPeriods, &s.EndReason,
		&s.RetryStrategy, &s.Version, &s.CreatedAt, &s.UpdatedAt, &s.NextRenewalAt)
	if err != nil {
		return subscriptionRow{}, err
	}
	cur, err := money.ParseCurrency(currency)
	if err != nil {
		return subscriptionRow{}, err
	}
	s.Amount = money.New(minor, cur)
	s.AnchorAt, s.CreatedAt, s.UpdatedAt = s.AnchorAt.UTC(), s.CreatedAt.UTC(), s.UpdatedAt.UTC()
	if s.NextRenewalAt != nil {
		t := s.NextRenewalAt.UTC()
		s.NextRenewalAt = &t
	}
	return s, nil
}

// lockSubscription serializes everything that changes one subscription. Outside the scheduler,
// take it through lockForChange, which locks the renewal task row first.
func lockSubscription(ctx context.Context, tx pgx.Tx, id uuid.UUID) (subscriptionRow, error) {
	s, err := scanSubscription(tx.QueryRow(ctx, subscriptionSelect+` WHERE s.id = $1 FOR UPDATE OF s`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return subscriptionRow{}, errNotFound
	}
	return s, err
}

func getSubscription(ctx context.Context, q db.Querier, merchantID string, id uuid.UUID) (subscriptionRow, error) {
	s, err := scanSubscription(q.QueryRow(ctx, subscriptionSelect+` WHERE s.id = $1 AND s.merchant_id = $2`, id, merchantID))
	if errors.Is(err, pgx.ErrNoRows) {
		return subscriptionRow{}, errNotFound
	}
	return s, err
}

func listSubscriptions(ctx context.Context, q db.Querier, merchantID string) ([]subscriptionRow, error) {
	rows, err := q.Query(ctx, subscriptionSelect+` WHERE s.merchant_id = $1 ORDER BY s.id DESC LIMIT 200`, merchantID)
	if err != nil {
		return nil, fmt.Errorf("list subscriptions: %w", err)
	}
	defer rows.Close()
	var out []subscriptionRow
	for rows.Next() {
		s, err := scanSubscription(rows)
		if err != nil {
			return nil, fmt.Errorf("scan subscription: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func insertSubscription(ctx context.Context, tx pgx.Tx, s domain.Subscription) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO subscriptions (id, merchant_id, plan_id, customer_ref, card_token, status, anchor_at, paid_periods, version, retry_strategy)
		VALUES ($1, $2, $3, $4, $5, $6, $7, 0, 1, $8)`,
		s.ID, s.MerchantID, s.PlanID, s.CustomerRef, s.CardToken, s.Status, s.AnchorAt, s.RetryStrategy)
	if err != nil {
		return fmt.Errorf("insert subscription: %w", err)
	}
	return nil
}

// saveSubscription writes the new state and bumps the version, which is also the aggregate_seq
// of the event the change emits.
func saveSubscription(ctx context.Context, tx pgx.Tx, s domain.Subscription) (int, error) {
	var version int
	err := tx.QueryRow(ctx, `
		UPDATE subscriptions
		SET status = $3, paid_periods = $4, end_reason = NULLIF($5, ''), version = version + 1, updated_at = now()
		WHERE id = $1 AND version = $2
		RETURNING version`, s.ID, s.Version, s.Status, s.PaidPeriods, s.EndReason).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("save subscription %s at version %d: %w", s.ID, s.Version, err)
	}
	return version, nil
}

type RenewalJSON struct {
	Period          int                  `json:"period"`
	Attempt         int                  `json:"attempt"`
	RenewalID       uuid.UUID            `json:"renewal_id"`
	Status          domain.RenewalStatus `json:"status"`
	PaymentID       *uuid.UUID           `json:"payment_id"`
	DeclineCategory *string              `json:"decline_category"`
	DeclineCode     *string              `json:"decline_code"`
	CreatedAt       time.Time            `json:"created_at"`
	UpdatedAt       time.Time            `json:"updated_at"`
}

func listRenewals(ctx context.Context, q db.Querier, subscriptionID uuid.UUID) ([]RenewalJSON, error) {
	rows, err := q.Query(ctx, `
		SELECT period, attempt, renewal_id, status, payment_id, decline_category, decline_code, created_at, updated_at
		FROM renewals WHERE subscription_id = $1 ORDER BY period, attempt`, subscriptionID)
	if err != nil {
		return nil, fmt.Errorf("list renewals: %w", err)
	}
	defer rows.Close()
	out := []RenewalJSON{}
	for rows.Next() {
		var r RenewalJSON
		if err := rows.Scan(&r.Period, &r.Attempt, &r.RenewalID, &r.Status, &r.PaymentID, &r.DeclineCategory, &r.DeclineCode, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan renewal: %w", err)
		}
		r.CreatedAt, r.UpdatedAt = r.CreatedAt.UTC(), r.UpdatedAt.UTC()
		out = append(out, r)
	}
	return out, rows.Err()
}

func lockRenewal(ctx context.Context, tx pgx.Tx, renewalID uuid.UUID) (domain.Renewal, error) {
	var r domain.Renewal
	err := tx.QueryRow(ctx, `
		SELECT subscription_id, period, attempt, renewal_id, status FROM renewals WHERE renewal_id = $1 FOR UPDATE`,
		renewalID).Scan(&r.SubscriptionID, &r.Period, &r.Attempt, &r.RenewalID, &r.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Renewal{}, errNotFound
	}
	return r, err
}
