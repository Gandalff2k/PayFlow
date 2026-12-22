package app

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// RetryReportRow compares the strategies on periods whose first attempt was declined. A period
// still waiting for a retry is open and left out of the rates.
type RetryReportRow struct {
	Strategy             string   `json:"strategy"`
	Currency             string   `json:"currency"`
	FailedPeriods        int64    `json:"failed_periods"`
	FailedAmount         int64    `json:"failed_amount_minor"`
	RecoveredPeriods     int64    `json:"recovered_periods"`
	RecoveredAmount      int64    `json:"recovered_amount_minor"`
	RecoveryRate         float64  `json:"recovery_rate"`
	Retries              int64    `json:"retries"`
	RetriesPerRecovery   *float64 `json:"retries_per_recovery"`
	MedianSecondsToRecov *float64 `json:"median_seconds_to_recover"`
	OpenPeriods          int64    `json:"open_periods"`
}

// RetryReport covers first attempts declined since `since`, optionally only for customers whose
// merchant reference starts with prefix (trafficgen names them by card kind).
func (s *Service) RetryReport(ctx context.Context, since time.Time, prefix string) ([]RetryReportRow, error) {
	rows, err := s.pool.Query(ctx, `
		WITH failed AS (
			SELECT r.subscription_id, r.period, s.retry_strategy, p.currency, p.amount_minor, r.updated_at AS failed_at,
			       (SELECT min(x.updated_at) FROM renewals x
			         WHERE x.subscription_id = r.subscription_id AND x.period = r.period AND x.status = 'captured') AS recovered_at,
			       (SELECT count(*) FROM renewals x
			         WHERE x.subscription_id = r.subscription_id AND x.period = r.period AND x.attempt > 1) AS retries,
			       s.status NOT IN ('suspended', 'canceled') AS live
			FROM renewals r
			JOIN subscriptions s ON s.id = r.subscription_id
			JOIN plans p ON p.id = s.plan_id
			WHERE r.attempt = 1 AND r.status = 'declined' AND r.updated_at >= $1 AND s.customer_ref LIKE $2 || '%'
		), marked AS (
			SELECT *, recovered_at IS NULL AND live AS open FROM failed
		)
		SELECT retry_strategy, currency,
		       count(*) FILTER (WHERE NOT open),
		       coalesce(sum(amount_minor) FILTER (WHERE NOT open), 0)::bigint,
		       count(*) FILTER (WHERE recovered_at IS NOT NULL),
		       coalesce(sum(amount_minor) FILTER (WHERE recovered_at IS NOT NULL), 0)::bigint,
		       coalesce(sum(retries) FILTER (WHERE NOT open), 0)::bigint,
		       extract(epoch FROM percentile_cont(0.5) WITHIN GROUP (ORDER BY recovered_at - failed_at)
		               FILTER (WHERE recovered_at IS NOT NULL))::float8,
		       count(*) FILTER (WHERE open)
		FROM marked
		GROUP BY retry_strategy, currency
		ORDER BY retry_strategy, currency`, since, prefix)
	if err != nil {
		return nil, fmt.Errorf("retry report: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (RetryReportRow, error) {
		var r RetryReportRow
		scanErr := row.Scan(&r.Strategy, &r.Currency, &r.FailedPeriods, &r.FailedAmount, &r.RecoveredPeriods,
			&r.RecoveredAmount, &r.Retries, &r.MedianSecondsToRecov, &r.OpenPeriods)
		if r.FailedAmount > 0 {
			r.RecoveryRate = float64(r.RecoveredAmount) / float64(r.FailedAmount)
		}
		if r.RecoveredPeriods > 0 {
			v := float64(r.Retries) / float64(r.RecoveredPeriods)
			r.RetriesPerRecovery = &v
		}
		return r, scanErr
	})
	if err != nil {
		return nil, fmt.Errorf("retry report: %w", err)
	}
	return out, nil
}
