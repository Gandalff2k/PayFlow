package contracts

import (
	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const (
	TopicSettlementEvents = "settlement.events"

	TypeDiscrepancyFound = "settlement.discrepancy_found"
	TypePayoutCompleted  = "payout.completed"
	TypePayoutFailed     = "payout.failed"
)

const (
	DiscrepancyMissingInBank   = "missing_in_bank"
	DiscrepancyMissingInLedger = "missing_in_ledger"
	DiscrepancyAmountMismatch  = "amount_mismatch"
	DiscrepancyDuplicateInBank = "duplicate_in_bank"
)

type DiscrepancyFound struct {
	DiscrepancyID uuid.UUID  `json:"discrepancy_id"`
	FileID        string     `json:"file_id"`
	Bank          string     `json:"bank"`
	Kind          string     `json:"kind"`
	ItemType      string     `json:"item_type"`
	ItemRef       string     `json:"item_ref"`
	PaymentID     *uuid.UUID `json:"payment_id,omitempty"`
	Currency      string     `json:"currency"`
	ExpectedMinor *int64     `json:"expected_minor,omitempty"`
	ActualMinor   *int64     `json:"actual_minor,omitempty"`
}

type PayoutCompleted struct {
	PayoutID   uuid.UUID    `json:"payout_id"`
	MerchantID string       `json:"merchant_id"`
	Amount     money.Amount `json:"amount"`
	RunID      uuid.UUID    `json:"run_id"`
	RailRef    string       `json:"rail_ref"`
}

type PayoutFailed struct {
	PayoutID   uuid.UUID    `json:"payout_id"`
	MerchantID string       `json:"merchant_id"`
	Amount     money.Amount `json:"amount"`
	RunID      uuid.UUID    `json:"run_id"`
	Code       string       `json:"code"`
}
