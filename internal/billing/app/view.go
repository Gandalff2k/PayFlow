package app

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/billing/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type PeriodJSON struct {
	Number int       `json:"number"`
	Start  time.Time `json:"start"`
	End    time.Time `json:"end"`
}

type SubscriptionJSON struct {
	ID            uuid.UUID       `json:"id"`
	MerchantID    string          `json:"merchant_id"`
	PlanID        uuid.UUID       `json:"plan_id"`
	CustomerRef   string          `json:"customer_ref"`
	Status        domain.Status   `json:"status"`
	Amount        money.Amount    `json:"amount"`
	Interval      domain.Interval `json:"interval"`
	IntervalCount int             `json:"interval_count"`
	PaidPeriods   int             `json:"paid_periods"`
	// CurrentPeriod is the period being paid for: the last paid one while active, the one
	// awaiting payment otherwise.
	CurrentPeriod PeriodJSON      `json:"current_period"`
	NextRenewalAt *time.Time      `json:"next_renewal_at"`
	EndReason     string          `json:"end_reason,omitempty"`
	RetryStrategy domain.Strategy `json:"retry_strategy"`
	Renewals      []RenewalJSON   `json:"renewals,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

func subscriptionJSON(r subscriptionRow, renewals []RenewalJSON) SubscriptionJSON {
	n := r.PaidPeriods
	if r.Status != domain.StatusActive {
		n++
	}
	n = max(n, 1)
	start, end := r.Period(n)
	return SubscriptionJSON{
		ID: r.ID, MerchantID: r.MerchantID, PlanID: r.PlanID, CustomerRef: r.CustomerRef, Status: r.Status,
		Amount: r.Amount, Interval: r.Interval, IntervalCount: r.IntervalCount, PaidPeriods: r.PaidPeriods,
		CurrentPeriod: PeriodJSON{Number: n, Start: start, End: end}, NextRenewalAt: r.NextRenewalAt,
		EndReason: r.EndReason, RetryStrategy: r.RetryStrategy, Renewals: renewals, CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
	}
}

func jsonResponse(status int, v any, outcome string) Response {
	body, err := json.Marshal(v)
	if err != nil {
		body = []byte(fmt.Sprintf(`{"error":{"code":"internal_error","message":%q}}`, err.Error()))
		status = http.StatusInternalServerError
	}
	return Response{Status: status, Body: body, Outcome: outcome}
}

func ErrorResponse(status int, code, message string, fields map[string]string) Response {
	var e struct {
		Error struct {
			Code    string            `json:"code"`
			Message string            `json:"message"`
			Fields  map[string]string `json:"fields,omitempty"`
		} `json:"error"`
	}
	e.Error.Code, e.Error.Message, e.Error.Fields = code, message, fields
	return jsonResponse(status, e, code)
}
