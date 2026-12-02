package app

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type FileJSON struct {
	ID            string          `json:"id"`
	Bank          string          `json:"bank"`
	Period        int64           `json:"period"`
	PeriodStart   *time.Time      `json:"period_start"`
	PeriodEnd     *time.Time      `json:"period_end"`
	Status        string          `json:"status"`
	RejectReason  string          `json:"reject_reason,omitempty"`
	Lines         int             `json:"lines"`
	Matched       int             `json:"matched"`
	Discrepancies int             `json:"discrepancies"`
	Totals        json.RawMessage `json:"totals"`
	CreatedAt     time.Time       `json:"created_at"`
}

// Files lists the newest files, with how many of their lines matched and how many discrepancies
// were raised against them.
func (s *Service) Files(ctx context.Context, bank string, limit int) ([]FileJSON, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT f.id, f.bank, f.period, f.period_start, f.period_end, f.status, f.reject_reason, f.lines,
		       (SELECT count(*) FROM file_lines l WHERE l.file_id = f.id AND l.match_status = 'matched')::int,
		       (SELECT count(*) FROM discrepancies d WHERE d.file_id = f.id)::int,
		       f.totals, f.created_at
		FROM files f
		WHERE $1 = '' OR f.bank = $1
		ORDER BY f.period DESC, f.bank
		LIMIT $2`, bank, limit)
	if err != nil {
		return nil, fmt.Errorf("list files: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[FileJSON])
}

type DiscrepancyJSON struct {
	ID            uuid.UUID  `json:"id"`
	Bank          string     `json:"bank"`
	FileID        string     `json:"file_id"`
	Kind          string     `json:"kind"`
	ItemType      string     `json:"item_type"`
	ItemRef       string     `json:"item_ref"`
	PaymentID     *uuid.UUID `json:"payment_id"`
	Currency      string     `json:"currency"`
	ExpectedMinor *int64     `json:"expected_minor"`
	ActualMinor   *int64     `json:"actual_minor"`
	Status        string     `json:"status"`
	CreatedAt     time.Time  `json:"created_at"`
	ResolvedAt    *time.Time `json:"resolved_at"`
}

type DiscrepancyFilter struct {
	FileID string
	Status string
	Limit  int
}

func (s *Service) Discrepancies(ctx context.Context, f DiscrepancyFilter) ([]DiscrepancyJSON, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, bank, file_id, kind, item_type, item_ref, payment_id, currency, expected_minor, actual_minor, status, created_at, resolved_at
		FROM discrepancies
		WHERE ($1 = '' OR file_id = $1) AND ($2 = '' OR status = $2)
		ORDER BY created_at DESC, id
		LIMIT $3`, f.FileID, f.Status, f.Limit)
	if err != nil {
		return nil, fmt.Errorf("list discrepancies: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[DiscrepancyJSON])
}

type PayoutJSON struct {
	ID          uuid.UUID `json:"id"`
	RunID       uuid.UUID `json:"run_id"`
	MerchantID  string    `json:"merchant_id"`
	Currency    string    `json:"currency"`
	AmountMinor int64     `json:"amount_minor"`
	Status      string    `json:"status"`
	RailRef     string    `json:"rail_ref,omitempty"`
	FailureCode string    `json:"failure_code,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

func (s *Service) Payouts(ctx context.Context, merchantID string, limit int) ([]PayoutJSON, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, run_id, merchant_id, currency, amount_minor, status, rail_ref, failure_code, created_at, updated_at
		FROM payouts
		WHERE $1 = '' OR merchant_id = $1
		ORDER BY created_at DESC, id
		LIMIT $2`, merchantID, limit)
	if err != nil {
		return nil, fmt.Errorf("list payouts: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[PayoutJSON])
}
