package domain

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Event interface {
	EventType() string
}

type PaymentCreated struct {
	PaymentID   uuid.UUID    `json:"payment_id"`
	MerchantID  string       `json:"merchant_id"`
	Amount      money.Amount `json:"amount"`
	CardToken   string       `json:"card_token"`
	Card        CardSummary  `json:"card,omitzero"`
	Description string       `json:"description,omitempty"`
	// Customer is in plaintext only in v1 events; from v2 it is stored as CustomerSealed and
	// filled in on read.
	Customer       Customer        `json:"customer,omitzero"`
	CustomerSealed *SealedCustomer `json:"customer_sealed,omitempty"`
	// Absent in the first events written, which were all customer-initiated.
	Initiator      Initiator  `json:"initiator,omitempty"`
	SubscriptionID *uuid.UUID `json:"subscription_id,omitempty"`
	RenewalID      *uuid.UUID `json:"renewal_id,omitempty"`
}

type RiskAssessed struct {
	Risk
}

type AttemptStarted struct {
	AttemptID uuid.UUID `json:"attempt_id"`
	Bank      string    `json:"bank"`
}

type AttemptApproved struct {
	AttemptID uuid.UUID `json:"attempt_id"`
	BankRef   string    `json:"bank_ref"`
}

type AttemptDeclined struct {
	AttemptID uuid.UUID `json:"attempt_id"`
	Decline   Decline   `json:"decline"`
}

type AttemptTimedOut struct {
	AttemptID uuid.UUID `json:"attempt_id"`
}

// InquiryInconclusive: the bank could not say what became of the attempt (still pending, no
// record, or the inquiry itself failed). Number counts the attempt's inquiries from 1.
type InquiryInconclusive struct {
	AttemptID uuid.UUID `json:"attempt_id"`
	Number    int       `json:"number"`
	Result    string    `json:"result"`
}

type ReversalStarted struct {
	AttemptID uuid.UUID `json:"attempt_id"`
}

type AttemptReversed struct {
	AttemptID uuid.UUID `json:"attempt_id"`
}

type PaymentCaptured struct {
	Amount money.Amount `json:"amount"`
	Fee    money.Amount `json:"fee"`
}

type PaymentDeclined struct {
	Decline Decline `json:"decline"`
}

type RefundStarted struct {
	RefundID uuid.UUID    `json:"refund_id"`
	Amount   money.Amount `json:"amount"`
	Reason   string       `json:"reason,omitempty"`
}

type RefundCompleted struct {
	RefundID uuid.UUID    `json:"refund_id"`
	Amount   money.Amount `json:"amount"`
	BankRef  string       `json:"bank_ref"`
}

type RefundFailed struct {
	RefundID uuid.UUID `json:"refund_id"`
	Code     string    `json:"code"`
}

// DisputeOpened and DisputeClosed record a chargeback that disputes runs; they never leave
// payments as integration events.
type DisputeOpened struct {
	DisputeID uuid.UUID    `json:"dispute_id"`
	Amount    money.Amount `json:"amount"`
}

type DisputeClosed struct {
	DisputeID uuid.UUID     `json:"dispute_id"`
	Outcome   DisputeStatus `json:"outcome"`
}

// AuthenticationRequired: the payment waits for the customer to pass a 3DS challenge, asked for by
// antifraud (risk) or by the issuer's decline (issuer).
type AuthenticationRequired struct {
	Challenge
	Reason string `json:"reason"`
}

type AuthenticationCompleted struct {
	ChallengeID string `json:"challenge_id"`
	Result      string `json:"result"`
}

func (AuthenticationRequired) EventType() string  { return "AuthenticationRequired" }
func (AuthenticationCompleted) EventType() string { return "AuthenticationCompleted" }
func (PaymentCreated) EventType() string          { return "PaymentCreated" }
func (RiskAssessed) EventType() string            { return "RiskAssessed" }
func (AttemptStarted) EventType() string          { return "AttemptStarted" }
func (AttemptApproved) EventType() string         { return "AttemptApproved" }
func (AttemptDeclined) EventType() string         { return "AttemptDeclined" }
func (AttemptTimedOut) EventType() string         { return "AttemptTimedOut" }
func (InquiryInconclusive) EventType() string     { return "InquiryInconclusive" }
func (ReversalStarted) EventType() string         { return "ReversalStarted" }
func (AttemptReversed) EventType() string         { return "AttemptReversed" }
func (PaymentCaptured) EventType() string         { return "PaymentCaptured" }
func (PaymentDeclined) EventType() string         { return "PaymentDeclined" }
func (RefundStarted) EventType() string           { return "RefundStarted" }
func (RefundCompleted) EventType() string         { return "RefundCompleted" }
func (RefundFailed) EventType() string            { return "RefundFailed" }
func (DisputeOpened) EventType() string           { return "DisputeOpened" }
func (DisputeClosed) EventType() string           { return "DisputeClosed" }

// schemaVersions holds the current schema version of each event type that has changed; every
// other type is at version 1. An additive field with a safe zero value does not bump a version.
var schemaVersions = map[string]int{
	RiskAssessed{}.EventType():   2,
	PaymentCreated{}.EventType(): 2,
}

func SchemaVersion(eventType string) int {
	if v, ok := schemaVersions[eventType]; ok {
		return v
	}
	return 1
}

// ErrFutureVersion: the event was written by newer code than this one (a rollback after a deploy).
var ErrFutureVersion = errors.New("event schema version newer than this code")

func Encode(e Event) (string, []byte, error) {
	b, err := json.Marshal(e)
	if err != nil {
		return "", nil, fmt.Errorf("encode %s: %w", e.EventType(), err)
	}
	return e.EventType(), b, nil
}

// Decode upcasts a payload stored at version to the type's current version, then decodes it.
// upcasted is how many versions it was lifted.
func Decode(eventType string, version int, payload []byte) (e Event, upcasted int, err error) {
	decode, ok := decoders[eventType]
	if !ok {
		return nil, 0, fmt.Errorf("unknown event type %q", eventType)
	}
	current := SchemaVersion(eventType)
	if version > current {
		return nil, 0, fmt.Errorf("%w: %s v%d, code knows v%d", ErrFutureVersion, eventType, version, current)
	}
	for v := version; v < current; v++ {
		up, ok := upcasters[eventType][v]
		if !ok {
			return nil, 0, fmt.Errorf("no upcaster for %s v%d", eventType, v)
		}
		if payload, err = up(payload); err != nil {
			return nil, 0, fmt.Errorf("upcast %s v%d: %w", eventType, v, err)
		}
		upcasted++
	}
	if e, err = decode(payload); err != nil {
		return nil, 0, fmt.Errorf("decode %s: %w", eventType, err)
	}
	return e, upcasted, nil
}

var decoders = map[string]func([]byte) (Event, error){
	PaymentCreated{}.EventType():          decodeAs[PaymentCreated],
	RiskAssessed{}.EventType():            decodeAs[RiskAssessed],
	AttemptStarted{}.EventType():          decodeAs[AttemptStarted],
	AttemptApproved{}.EventType():         decodeAs[AttemptApproved],
	AttemptDeclined{}.EventType():         decodeAs[AttemptDeclined],
	AttemptTimedOut{}.EventType():         decodeAs[AttemptTimedOut],
	InquiryInconclusive{}.EventType():     decodeAs[InquiryInconclusive],
	ReversalStarted{}.EventType():         decodeAs[ReversalStarted],
	AttemptReversed{}.EventType():         decodeAs[AttemptReversed],
	PaymentCaptured{}.EventType():         decodeAs[PaymentCaptured],
	PaymentDeclined{}.EventType():         decodeAs[PaymentDeclined],
	RefundStarted{}.EventType():           decodeAs[RefundStarted],
	RefundCompleted{}.EventType():         decodeAs[RefundCompleted],
	RefundFailed{}.EventType():            decodeAs[RefundFailed],
	DisputeOpened{}.EventType():           decodeAs[DisputeOpened],
	DisputeClosed{}.EventType():           decodeAs[DisputeClosed],
	AuthenticationRequired{}.EventType():  decodeAs[AuthenticationRequired],
	AuthenticationCompleted{}.EventType(): decodeAs[AuthenticationCompleted],
}

func decodeAs[T Event](payload []byte) (Event, error) {
	var v T
	if err := json.Unmarshal(payload, &v); err != nil {
		return nil, err
	}
	return v, nil
}
