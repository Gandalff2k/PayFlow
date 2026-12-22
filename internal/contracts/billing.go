package contracts

import (
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const (
	TopicBillingEvents = "billing.events"

	TypeRenewalDue            = "billing.renewal_due"
	TypeSubscriptionActivated = "subscription.activated"
	TypeSubscriptionRenewed   = "subscription.renewed"
	TypeSubscriptionPastDue   = "subscription.past_due"
	TypeSubscriptionSuspended = "subscription.suspended"
	TypeSubscriptionCanceled  = "subscription.canceled"
)

// RenewalDue is a request to payments expressed as an event; it never reaches merchants.
type RenewalDue struct {
	SubscriptionID uuid.UUID    `json:"subscription_id"`
	RenewalID      uuid.UUID    `json:"renewal_id"`
	MerchantID     string       `json:"merchant_id"`
	CustomerRef    string       `json:"customer_ref"`
	CardToken      string       `json:"card_token"`
	Amount         money.Amount `json:"amount"`
	Period         int          `json:"period"`
	Attempt        int          `json:"attempt"`
}

type SubscriptionActivated struct {
	SubscriptionID uuid.UUID `json:"subscription_id"`
	MerchantID     string    `json:"merchant_id"`
	Status         string    `json:"status"`
	PlanID         uuid.UUID `json:"plan_id"`
	PaymentID      uuid.UUID `json:"payment_id"`
	Period         int       `json:"period"`
	PeriodStart    time.Time `json:"period_start"`
	PeriodEnd      time.Time `json:"period_end"`
}

type SubscriptionRenewed struct {
	SubscriptionID uuid.UUID `json:"subscription_id"`
	MerchantID     string    `json:"merchant_id"`
	Status         string    `json:"status"`
	PaymentID      uuid.UUID `json:"payment_id"`
	Period         int       `json:"period"`
	PeriodStart    time.Time `json:"period_start"`
	PeriodEnd      time.Time `json:"period_end"`
}

type SubscriptionPastDue struct {
	SubscriptionID uuid.UUID `json:"subscription_id"`
	MerchantID     string    `json:"merchant_id"`
	Status         string    `json:"status"`
	PaymentID      uuid.UUID `json:"payment_id"`
	Period         int       `json:"period"`
	Decline        Decline   `json:"decline"`
	Attempt        int       `json:"attempt"`
	NextRetryAt    time.Time `json:"next_retry_at"`
}

type SubscriptionSuspended struct {
	SubscriptionID uuid.UUID `json:"subscription_id"`
	MerchantID     string    `json:"merchant_id"`
	Status         string    `json:"status"`
	Period         int       `json:"period"`
	Reason         string    `json:"reason"`
	Attempts       int       `json:"attempts"`
}

type SubscriptionCanceled struct {
	SubscriptionID uuid.UUID `json:"subscription_id"`
	MerchantID     string    `json:"merchant_id"`
	Status         string    `json:"status"`
	Reason         string    `json:"reason"`
}
