package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/disputes/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type DisputeJSON struct {
	ID             uuid.UUID        `json:"id"`
	MerchantID     string           `json:"merchant_id"`
	PaymentID      uuid.UUID        `json:"payment_id"`
	SubscriptionID *uuid.UUID       `json:"subscription_id,omitempty"`
	Bank           string           `json:"bank"`
	CaseID         string           `json:"case_id"`
	Amount         money.Amount     `json:"amount"`
	Fee            money.Amount     `json:"fee"`
	Reason         string           `json:"reason"`
	Fraud          bool             `json:"fraud"`
	Status         domain.Status    `json:"status"`
	Funds          domain.Funds     `json:"funds"`
	RespondBy      time.Time        `json:"respond_by"`
	Resolution     string           `json:"resolution,omitempty"`
	Response       *domain.Response `json:"response,omitempty"`
	Evidence       json.RawMessage  `json:"evidence,omitempty"`
	Steps          []StepView       `json:"steps,omitempty"`
	CreatedAt      time.Time        `json:"created_at"`
	UpdatedAt      time.Time        `json:"updated_at"`
}

func disputeJSON(d domain.Dispute) DisputeJSON {
	return DisputeJSON{
		ID: d.ID, MerchantID: d.MerchantID, PaymentID: d.PaymentID, SubscriptionID: d.SubscriptionID, Bank: d.Bank,
		CaseID: d.CaseID, Amount: d.Amount, Fee: d.Fee, Reason: d.Reason, Fraud: d.Fraud, Status: d.Status, Funds: d.Funds,
		RespondBy: d.RespondBy, Resolution: d.Resolution, Response: d.Response, Evidence: d.Evidence,
		CreatedAt: d.CreatedAt, UpdatedAt: d.UpdatedAt,
	}
}

// Get shows a dispute to its merchant. merchantID "" is the console's ops view, which also sees
// unmatched disputes that belong to no merchant.
func (s *Service) Get(ctx context.Context, merchantID string, id uuid.UUID) (DisputeJSON, bool, error) {
	d, err := loadDispute(ctx, s.pool, id)
	if errors.Is(err, ErrNotFound) || (err == nil && merchantID != "" && d.MerchantID != merchantID) {
		return DisputeJSON{}, false, nil
	}
	if err != nil {
		return DisputeJSON{}, false, err
	}
	out := disputeJSON(d)
	if out.Steps, err = listSteps(ctx, s.pool, id); err != nil {
		return DisputeJSON{}, false, err
	}
	return out, true, nil
}

type Filter struct {
	MerchantID string
	PaymentID  *uuid.UUID
	Status     string
	Limit      int
}

func (s *Service) List(ctx context.Context, f Filter) ([]DisputeJSON, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+disputeColumns+` FROM disputes
		WHERE ($1 = '' OR merchant_id = $1) AND ($2::uuid IS NULL OR payment_id = $2) AND ($3 = '' OR status = $3)
		ORDER BY id DESC LIMIT $4`, f.MerchantID, f.PaymentID, f.Status, f.Limit)
	if err != nil {
		return nil, fmt.Errorf("list disputes: %w", err)
	}
	defer rows.Close()
	out := []DisputeJSON{}
	for rows.Next() {
		d, err := scanDispute(rows)
		if err != nil {
			return nil, err
		}
		j := disputeJSON(d)
		j.Evidence = nil
		out = append(out, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list disputes: %w", err)
	}
	return out, nil
}
