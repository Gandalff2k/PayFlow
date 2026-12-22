// Package contracts holds integration event types shared by producers and consumers. A change here
// changes the contract for every consumer: add fields, never rename or retype them.
package contracts

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const (
	TopicPaymentsEvents = "payments.events"

	TypePaymentCaptured = "payment.captured"
	TypePaymentDeclined = "payment.declined"
	TypePaymentRefunded = "payment.refunded"

	HeaderType          = "type"
	HeaderSchemaVersion = "schema_version"
	HeaderEventID       = "event_id"
	HeaderCorrelationID = "correlation_id"
)

type Envelope struct {
	EventID       uuid.UUID       `json:"event_id"`
	Type          string          `json:"type"`
	SchemaVersion int             `json:"schema_version"`
	AggregateID   uuid.UUID       `json:"aggregate_id"`
	AggregateSeq  int             `json:"aggregate_seq"`
	CorrelationID string          `json:"correlation_id"`
	CausationID   string          `json:"causation_id"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Producer      string          `json:"producer"`
	Data          json.RawMessage `json:"data"`
}

type Decline struct {
	Category string `json:"category"`
	Code     string `json:"code"`
	Bank     string `json:"bank"`
}

const (
	InitiatorCustomer = "customer"
	InitiatorMerchant = "merchant"
)

type PaymentCaptured struct {
	PaymentID  uuid.UUID    `json:"payment_id"`
	MerchantID string       `json:"merchant_id"`
	Amount     money.Amount `json:"amount"`
	Fee        money.Amount `json:"fee"`
	Initiator  string       `json:"initiator"`
	Bank       string       `json:"bank"`
	Attempts   int          `json:"attempts"`
	// Renewals only.
	SubscriptionID *uuid.UUID `json:"subscription_id,omitempty"`
	RenewalID      *uuid.UUID `json:"renewal_id,omitempty"`
}

type PaymentDeclined struct {
	PaymentID  uuid.UUID    `json:"payment_id"`
	MerchantID string       `json:"merchant_id"`
	Amount     money.Amount `json:"amount"`
	Initiator  string       `json:"initiator"`
	Decline    Decline      `json:"decline"`
	Attempts   int          `json:"attempts"`
	// Renewals only.
	SubscriptionID *uuid.UUID `json:"subscription_id,omitempty"`
	RenewalID      *uuid.UUID `json:"renewal_id,omitempty"`
}

type PaymentRefunded struct {
	PaymentID     uuid.UUID    `json:"payment_id"`
	RefundID      uuid.UUID    `json:"refund_id"`
	MerchantID    string       `json:"merchant_id"`
	Amount        money.Amount `json:"amount"`
	RefundedTotal money.Amount `json:"refunded_total"`
	Bank          string       `json:"bank"`
	Reason        string       `json:"reason,omitempty"`
}
