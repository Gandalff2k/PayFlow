package contracts

import (
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const (
	TopicDisputesEvents = "disputes.events"

	TypeDisputeOpened = "dispute.opened"
	TypeDisputeWon    = "dispute.won"
	TypeDisputeLost   = "dispute.lost"
)

const (
	ResolutionBank      = "bank"
	ResolutionWithdrawn = "withdrawn"
	ResolutionAccepted  = "accepted"
	ResolutionDeadline  = "deadline"
)

type DisputeOpened struct {
	DisputeID      uuid.UUID    `json:"dispute_id"`
	PaymentID      uuid.UUID    `json:"payment_id"`
	MerchantID     string       `json:"merchant_id"`
	Amount         money.Amount `json:"amount"`
	ReasonCode     string       `json:"reason_code"`
	Fraud          bool         `json:"fraud"`
	RespondBy      time.Time    `json:"respond_by"`
	SubscriptionID *uuid.UUID   `json:"subscription_id,omitempty"`
}

type DisputeWon struct {
	DisputeID  uuid.UUID    `json:"dispute_id"`
	PaymentID  uuid.UUID    `json:"payment_id"`
	MerchantID string       `json:"merchant_id"`
	Amount     money.Amount `json:"amount"`
	Resolution string       `json:"resolution"`
}

type DisputeLost struct {
	DisputeID      uuid.UUID    `json:"dispute_id"`
	PaymentID      uuid.UUID    `json:"payment_id"`
	MerchantID     string       `json:"merchant_id"`
	Amount         money.Amount `json:"amount"`
	Fee            money.Amount `json:"fee"`
	Fraud          bool         `json:"fraud"`
	Resolution     string       `json:"resolution"`
	SubscriptionID *uuid.UUID   `json:"subscription_id,omitempty"`
}
