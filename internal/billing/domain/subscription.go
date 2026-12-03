package domain

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Interval string

const (
	IntervalMonth  Interval = "month"
	IntervalDay    Interval = "day"
	IntervalMinute Interval = "minute" // demos and smoke tests
)

func ParseInterval(s string) (Interval, error) {
	switch i := Interval(s); i {
	case IntervalMonth, IntervalDay, IntervalMinute:
		return i, nil
	default:
		return "", fmt.Errorf("unknown interval %q", s)
	}
}

type Status string

const (
	StatusIncomplete Status = "incomplete"
	StatusActive     Status = "active"
	StatusPastDue    Status = "past_due"
	StatusSuspended  Status = "suspended"
	StatusCanceled   Status = "canceled"
)

func (s Status) Final() bool { return s == StatusSuspended || s == StatusCanceled }

type RenewalStatus string

const (
	RenewalPending  RenewalStatus = "pending"
	RenewalCaptured RenewalStatus = "captured"
	RenewalDeclined RenewalStatus = "declined"
)

const (
	ReasonHardDecline      = "hard_decline"
	ReasonRetriesExhausted = "retries_exhausted"
	ReasonMerchant         = "merchant"
	ReasonDisputeLost      = "dispute_lost"
)

var (
	ErrStaleOutcome = errors.New("renewal already settled")
	ErrFinal        = errors.New("subscription already ended")
)

type Subscription struct {
	ID            uuid.UUID
	MerchantID    string
	PlanID        uuid.UUID
	CustomerRef   string
	CardToken     string
	Amount        money.Amount
	Interval      Interval
	IntervalCount int
	Status        Status
	AnchorAt      time.Time
	PaidPeriods   int
	EndReason     string
	RetryStrategy Strategy
	Version       int
}

// Period returns [start, end) of period n (1-based). Bounds are computed from the anchor, not from
// the previous period, so month-end clamping never drifts: anchor Jan 31 gives Feb 28, then
// Mar 31, not Mar 28.
func (s Subscription) Period(n int) (start, end time.Time) {
	return s.boundary(n - 1), s.boundary(n)
}

func (s Subscription) boundary(k int) time.Time {
	steps := k * s.IntervalCount
	a := s.AnchorAt.UTC()
	switch s.Interval {
	case IntervalMonth:
		return AddMonths(a, steps)
	case IntervalDay:
		return a.AddDate(0, 0, steps)
	default:
		return a.Add(time.Duration(steps) * time.Minute)
	}
}

// AddMonths keeps the anchor's day of month, clamped to the target month's length.
func AddMonths(anchor time.Time, months int) time.Time {
	y, m, d := anchor.Date()
	total := int(m) - 1 + months
	year, month := y+floorDiv(total, 12), time.Month(floorMod(total, 12)+1)
	day := min(d, daysIn(year, month))
	h, mi, sec := anchor.Clock()
	return time.Date(year, month, day, h, mi, sec, anchor.Nanosecond(), time.UTC)
}

func daysIn(year int, month time.Month) int {
	return time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC).Day()
}

func floorDiv(a, b int) int {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

func floorMod(a, b int) int { return a - floorDiv(a, b)*b }

// RetryPolicy holds the delay before attempt 2, 3, … of one period, counted from the decline.
type RetryPolicy []time.Duration

func (p RetryPolicy) DelayAfter(attempt int) (time.Duration, bool) {
	if attempt < 1 || attempt > len(p) {
		return 0, false
	}
	return p[attempt-1], true
}

type Renewal struct {
	SubscriptionID uuid.UUID
	Period         int
	Attempt        int
	RenewalID      uuid.UUID
	Status         RenewalStatus
}

type Outcome struct {
	PaymentID uuid.UUID
	Captured  bool
	Decline   contracts.Decline
}

// Due is the next renewal to schedule.
type Due struct {
	Period  int
	Attempt int
	At      time.Time
}

type Event struct {
	Type string
	Data any
}

type Transition struct {
	Subscription  Subscription
	RenewalStatus RenewalStatus
	Due           *Due
	Event         *Event
}

// ApplyOutcome decides what a payment outcome does to a subscription. Hard declines are never
// retried; soft ones are retried while the policy has delays left. An outcome for an ended
// subscription only settles its renewal.
func ApplyOutcome(sub Subscription, r Renewal, o Outcome, now time.Time, retries Retries) (Transition, error) {
	if r.Status != RenewalPending {
		return Transition{}, fmt.Errorf("%w: renewal %s is %s", ErrStaleOutcome, r.RenewalID, r.Status)
	}
	t := Transition{Subscription: sub, RenewalStatus: RenewalDeclined}
	if o.Captured {
		t.RenewalStatus = RenewalCaptured
	}
	if sub.Status.Final() {
		return t, nil
	}

	next := &t.Subscription
	switch {
	case o.Captured:
		first := next.PaidPeriods == 0
		next.PaidPeriods = max(next.PaidPeriods, r.Period)
		next.Status = StatusActive
		start, end := next.Period(r.Period)
		t.Due = &Due{Period: r.Period + 1, Attempt: 1, At: end}
		if first {
			t.Event = &Event{Type: contracts.TypeSubscriptionActivated, Data: contracts.SubscriptionActivated{
				SubscriptionID: next.ID, MerchantID: next.MerchantID, Status: string(next.Status), PlanID: next.PlanID,
				PaymentID: o.PaymentID, Period: r.Period, PeriodStart: start, PeriodEnd: end,
			}}
		} else {
			t.Event = &Event{Type: contracts.TypeSubscriptionRenewed, Data: contracts.SubscriptionRenewed{
				SubscriptionID: next.ID, MerchantID: next.MerchantID, Status: string(next.Status),
				PaymentID: o.PaymentID, Period: r.Period, PeriodStart: start, PeriodEnd: end,
			}}
		}
	case o.Decline.Category == "soft":
		at, ok := retries.RetryAt(sub, r, o.Decline.Code, now)
		if !ok {
			return suspend(t, r, ReasonRetriesExhausted), nil
		}
		next.Status = StatusPastDue
		t.Due = &Due{Period: r.Period, Attempt: r.Attempt + 1, At: at}
		t.Event = &Event{Type: contracts.TypeSubscriptionPastDue, Data: contracts.SubscriptionPastDue{
			SubscriptionID: next.ID, MerchantID: next.MerchantID, Status: string(next.Status),
			PaymentID: o.PaymentID, Period: r.Period, Decline: o.Decline, Attempt: r.Attempt, NextRetryAt: at,
		}}
	default:
		return suspend(t, r, ReasonHardDecline), nil
	}
	return t, nil
}

func suspend(t Transition, r Renewal, reason string) Transition {
	t.Subscription.Status = StatusSuspended
	t.Subscription.EndReason = reason
	t.Event = &Event{Type: contracts.TypeSubscriptionSuspended, Data: contracts.SubscriptionSuspended{
		SubscriptionID: t.Subscription.ID, MerchantID: t.Subscription.MerchantID, Status: string(StatusSuspended),
		Period: r.Period, Reason: reason, Attempts: r.Attempt,
	}}
	return t
}

func Cancel(sub Subscription, reason string) (Transition, error) {
	if sub.Status.Final() {
		return Transition{}, fmt.Errorf("%w: %s", ErrFinal, sub.Status)
	}
	sub.Status = StatusCanceled
	sub.EndReason = reason
	return Transition{Subscription: sub, Event: &Event{Type: contracts.TypeSubscriptionCanceled, Data: contracts.SubscriptionCanceled{
		SubscriptionID: sub.ID, MerchantID: sub.MerchantID, Status: string(StatusCanceled), Reason: reason,
	}}}, nil
}
