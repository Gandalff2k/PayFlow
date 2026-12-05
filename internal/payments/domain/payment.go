package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Status string

const (
	StatusProcessing Status = "processing"
	// StatusRequiresAction: waiting for the customer to pass a 3DS challenge.
	StatusRequiresAction    Status = "requires_action"
	StatusCaptured          Status = "captured"
	StatusDeclined          Status = "declined"
	StatusPartiallyRefunded Status = "partially_refunded"
	StatusRefunded          Status = "refunded"
)

// Initiator: customer-initiated (the cardholder is present) or merchant-initiated (renewals).
type Initiator string

const (
	InitiatorCustomer Initiator = "customer"
	InitiatorMerchant Initiator = "merchant"
)

type AttemptStatus string

const (
	AttemptStatusStarted  AttemptStatus = "started"
	AttemptStatusApproved AttemptStatus = "approved"
	AttemptStatusDeclined AttemptStatus = "declined"
	AttemptStatusTimedOut AttemptStatus = "timed_out"
	// Reversing: the last inquiry failed and a reversal is being sent; nothing can capture the
	// attempt any more, because the reversal may already have voided it at the bank.
	AttemptStatusReversing AttemptStatus = "reversing"
	AttemptStatusReversed  AttemptStatus = "reversed"
)

type RefundStatus string

const (
	RefundStatusPending   RefundStatus = "pending"
	RefundStatusCompleted RefundStatus = "completed"
	RefundStatusFailed    RefundStatus = "failed"
)

type DeclineCategory string

const (
	DeclineSoft DeclineCategory = "soft"
	DeclineHard DeclineCategory = "hard"
)

// Codes set by payments itself rather than by a bank.
const (
	CodeBankUnreachable  = "bank_unreachable"
	CodeProcessingError  = "processing_error"
	CodeBankTimeout      = "bank_timeout"
	CodeFraudSuspected   = "fraud_suspected"
	CodeRiskUnavailable  = "risk_unavailable"
	CodeCardNotFound     = "card_not_found"
	CodeVaultUnavailable = "vault_unavailable"

	CodeAuthenticationRequired    = "authentication_required"
	CodeAuthenticationFailed      = "authentication_failed"
	CodeAuthenticationAbandoned   = "authentication_abandoned"
	CodeAuthenticationUnavailable = "authentication_unavailable"
)

// 3DS: why a challenge was asked for, and how it ended.
const (
	AuthReasonRisk   = "risk"
	AuthReasonIssuer = "issuer"

	AuthAuthenticated = "authenticated"
	AuthFailed        = "failed"
	AuthAbandoned     = "abandoned"
)

// Challenge is a 3DS challenge the ACS created for this payment.
type Challenge struct {
	ID        string    `json:"challenge_id"`
	URL       string    `json:"challenge_url"`
	ExpiresAt time.Time `json:"expires_at"`
}

type Authentication struct {
	Challenge
	Reason string
	// Result is empty while the customer is on the challenge.
	Result string
}

// CardSummary is all payments keeps of a card: enough to show it, nothing to charge it.
type CardSummary struct {
	Last4 string `json:"last4"`
	Brand string `json:"brand"`
}

// Customer holds the signals the merchant sent about the person paying; every field is optional.
type Customer struct {
	Email    string `json:"email,omitempty"`
	IP       string `json:"ip,omitempty"`
	DeviceID string `json:"device_id,omitempty"`
	// Erased: the customer's key was deleted, so the fields can no longer be read.
	Erased bool `json:"erased,omitempty"`
}

// SealedCustomer is the customer encrypted with its subject's key. Deleting the key
// erases the customer from every event that holds it.
type SealedCustomer struct {
	KeyID      uuid.UUID `json:"key_id"`
	Nonce      []byte    `json:"nonce"`
	Ciphertext []byte    `json:"ciphertext"`
}

type RiskDecision string

const (
	RiskApprove   RiskDecision = "approve"
	RiskDecline   RiskDecision = "decline"
	RiskChallenge RiskDecision = "challenge"
)

// Risk is antifraud's answer, or the merchant's fail policy when antifraud did not answer
// (Unavailable).
type Risk struct {
	Decision RiskDecision `json:"decision"`
	Hits     []RuleHit    `json:"hits,omitempty"`
	// RulesetVersion is antifraud's ruleset the decision was made with; 0 when unknown (events
	// recorded before rule versions existed).
	RulesetVersion int64 `json:"ruleset_version,omitempty"`
	// Score is antifraud's, 0..100; absent in older events.
	Score       int  `json:"score,omitempty"`
	Unavailable bool `json:"unavailable,omitempty"`
}

// RuleHit is an active antifraud rule version that fired; Version 0 when unknown.
type RuleHit struct {
	Rule    string `json:"rule"`
	Version int    `json:"version"`
}

func (r Risk) RuleNames() []string {
	out := make([]string, len(r.Hits))
	for i, h := range r.Hits {
		out[i] = h.Rule
	}
	return out
}

type Decline struct {
	Category DeclineCategory `json:"category"`
	Code     string          `json:"code"`
	Bank     string          `json:"bank"`
}

var (
	ErrInvalidTransition     = errors.New("invalid transition")
	ErrNotRefundable         = errors.New("payment not refundable")
	ErrRefundInProgress      = errors.New("refund in progress")
	ErrRefundExceedsCaptured = errors.New("refund exceeds captured amount")
	ErrInvalidAmount         = errors.New("amount must be positive")
	ErrUnknownRefund         = errors.New("unknown refund")
	ErrPaymentDisputed       = errors.New("payment has an open dispute")
)

type DisputeStatus string

const (
	DisputeOpen DisputeStatus = "open"
	DisputeWon  DisputeStatus = "won"
	DisputeLost DisputeStatus = "lost"
)

// Dispute is payments' copy of a chargeback, learned from disputes.events: enough to refuse a
// refund while it is open and to keep a lost amount out of what can still be refunded.
type Dispute struct {
	ID     uuid.UUID
	Amount money.Amount
	Status DisputeStatus
}

type Attempt struct {
	ID        uuid.UUID
	Bank      string
	Status    AttemptStatus
	BankRef   string
	Decline   *Decline
	Inquiries int
}

type Refund struct {
	ID          uuid.UUID
	Amount      money.Amount
	Reason      string
	Status      RefundStatus
	BankRef     string
	FailureCode string
}

// Payment is rebuilt from its events; Version is the number of events applied.
type Payment struct {
	ID         uuid.UUID
	MerchantID string
	Amount     money.Amount
	CardToken  string
	// Card is zero for payments created before vault and for tokens vault did not resolve.
	Card        CardSummary
	Description string
	// Customer is empty while CustomerSealed is set: only a read for the merchant opens it.
	Customer       Customer
	CustomerSealed *SealedCustomer
	Initiator      Initiator
	// SubscriptionID and RenewalID are set for renewals; uuid.Nil otherwise.
	SubscriptionID uuid.UUID
	RenewalID      uuid.UUID
	Status         Status
	// Risk is nil for payments created before antifraud existed.
	Risk *Risk
	// Attempts in order, one per bank tried; the last one is current.
	Attempts []Attempt
	// Decline is set once the payment is declined: the last attempt's decline, or bank_timeout.
	Decline  *Decline
	Fee      money.Amount
	Refunded money.Amount
	Refunds  []Refund
	Disputes []Dispute
	// Authentication is the payment's 3DS challenge; there is at most one.
	Authentication *Authentication
	Version        int
}

// Authenticated is the challenge id every attempt after a passed 3DS carries to the bank.
func (p Payment) Authenticated() string {
	if p.Authentication != nil && p.Authentication.Result == AuthAuthenticated {
		return p.Authentication.ID
	}
	return ""
}

func (p Payment) Exists() bool { return p.Version > 0 }

// Attempt is the current attempt; zero before the payment exists.
func (p Payment) Attempt() Attempt {
	if len(p.Attempts) == 0 {
		return Attempt{}
	}
	return p.Attempts[len(p.Attempts)-1]
}

func (p Payment) ApprovedAttempt() (Attempt, bool) {
	for _, a := range p.Attempts {
		if a.Status == AttemptStatusApproved {
			return a, true
		}
	}
	return Attempt{}, false
}

func (p Payment) TriedBanks() []string {
	out := make([]string, len(p.Attempts))
	for i, a := range p.Attempts {
		out[i] = a.Bank
	}
	return out
}

func (p Payment) PendingRefund() (Refund, bool) {
	for _, r := range p.Refunds {
		if r.Status == RefundStatusPending {
			return r, true
		}
	}
	return Refund{}, false
}

func (p Payment) Refund(id uuid.UUID) (Refund, bool) {
	for _, r := range p.Refunds {
		if r.ID == id {
			return r, true
		}
	}
	return Refund{}, false
}

// Refundable is what the customer has not got back yet, by refund or by a lost chargeback.
func (p Payment) Refundable() (money.Amount, error) {
	left, err := p.Amount.Sub(p.Refunded)
	for _, d := range p.Disputes {
		if err == nil && d.Status == DisputeLost {
			left, err = left.Sub(d.Amount)
		}
	}
	return left, err
}

func (p Payment) Dispute(id uuid.UUID) (Dispute, bool) {
	for _, d := range p.Disputes {
		if d.ID == id {
			return d, true
		}
	}
	return Dispute{}, false
}

func (p Payment) HasOpenDispute() bool {
	for _, d := range p.Disputes {
		if d.Status == DisputeOpen {
			return true
		}
	}
	return false
}
