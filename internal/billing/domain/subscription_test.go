package domain

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"pgregory.net/rapid"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func date(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 10, 30, 0, 0, time.UTC) }

func TestMonthPeriodsKeepTheAnchorDay(t *testing.T) {
	s := Subscription{AnchorAt: date(2026, time.January, 31), Interval: IntervalMonth, IntervalCount: 1}
	want := []time.Time{
		date(2026, time.January, 31), date(2026, time.February, 28), date(2026, time.March, 31),
		date(2026, time.April, 30), date(2026, time.May, 31),
	}
	for n := 1; n < len(want); n++ {
		start, end := s.Period(n)
		if !start.Equal(want[n-1]) || !end.Equal(want[n]) {
			t.Fatalf("period %d: %s – %s, want %s – %s", n, start, end, want[n-1], want[n])
		}
	}
	leap := Subscription{AnchorAt: date(2027, time.December, 29), Interval: IntervalMonth, IntervalCount: 2}
	if _, end := leap.Period(1); !end.Equal(date(2028, time.February, 29)) {
		t.Fatalf("leap year: %s", end)
	}
}

func TestPeriodsProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		anchor := time.Date(rapid.IntRange(2000, 2100).Draw(t, "y"), time.Month(rapid.IntRange(1, 12).Draw(t, "m")),
			rapid.IntRange(1, 31).Draw(t, "d"), 12, 0, 0, 0, time.UTC)
		s := Subscription{
			AnchorAt: anchor, IntervalCount: rapid.IntRange(1, 12).Draw(t, "count"),
			Interval: rapid.SampledFrom([]Interval{IntervalMonth, IntervalDay, IntervalMinute}).Draw(t, "interval"),
		}
		_, prevEnd := s.Period(1)
		for n := 2; n <= 30; n++ {
			start, end := s.Period(n)
			if !start.Equal(prevEnd) || !end.After(start) {
				t.Fatalf("period %d not contiguous/increasing: %s %s after %s", n, start, end, prevEnd)
			}
			if s.Interval == IntervalMonth && end.Day() != min(anchor.Day(), daysIn(end.Year(), end.Month())) {
				t.Fatalf("period %d ends on day %d, anchor day %d", n, end.Day(), anchor.Day())
			}
			prevEnd = end
		}
	})
}

var (
	now     = date(2026, time.March, 1)
	retries = Retries{Fixed: RetryPolicy{time.Hour, 2 * time.Hour}}
	soft    = contracts.Decline{Category: "soft", Code: "insufficient_funds", Bank: "bank_a"}
	hard    = contracts.Decline{Category: "hard", Code: "stolen_card", Bank: "bank_a"}
)

func sub(status Status, paid int) Subscription {
	return Subscription{
		ID: uuid.New(), MerchantID: "m", PlanID: uuid.New(), Amount: money.New(999, money.USD),
		Interval: IntervalMonth, IntervalCount: 1, AnchorAt: date(2026, time.January, 15), Status: status, PaidPeriods: paid,
	}
}

func renewal(period, attempt int) Renewal {
	return Renewal{Period: period, Attempt: attempt, RenewalID: uuid.New(), Status: RenewalPending}
}

func TestTransitions(t *testing.T) {
	tests := []struct {
		name       string
		sub        Subscription
		renewal    Renewal
		outcome    Outcome
		wantStatus Status
		wantEvent  string
		wantDue    *Due
		wantPaid   int
	}{
		{"first period paid activates", sub(StatusIncomplete, 0), renewal(1, 1), Outcome{Captured: true},
			StatusActive, contracts.TypeSubscriptionActivated, &Due{2, 1, date(2026, time.February, 15)}, 1},
		{"renewal paid", sub(StatusActive, 1), renewal(2, 1), Outcome{Captured: true},
			StatusActive, contracts.TypeSubscriptionRenewed, &Due{3, 1, date(2026, time.March, 15)}, 2},
		{"soft decline goes past due", sub(StatusActive, 1), renewal(2, 1), Outcome{Decline: soft},
			StatusPastDue, contracts.TypeSubscriptionPastDue, &Due{2, 2, now.Add(time.Hour)}, 1},
		{"retry recovers", sub(StatusPastDue, 1), renewal(2, 2), Outcome{Captured: true},
			StatusActive, contracts.TypeSubscriptionRenewed, &Due{3, 1, date(2026, time.March, 15)}, 2},
		{"first period retry recovers as activation", sub(StatusPastDue, 0), renewal(1, 2), Outcome{Captured: true},
			StatusActive, contracts.TypeSubscriptionActivated, &Due{2, 1, date(2026, time.February, 15)}, 1},
		{"last soft decline suspends", sub(StatusPastDue, 1), renewal(2, 3), Outcome{Decline: soft},
			StatusSuspended, contracts.TypeSubscriptionSuspended, nil, 1},
		{"hard decline suspends at once", sub(StatusActive, 1), renewal(2, 1), Outcome{Decline: hard},
			StatusSuspended, contracts.TypeSubscriptionSuspended, nil, 1},
		{"outcome after cancel changes nothing", sub(StatusCanceled, 1), renewal(2, 1), Outcome{Captured: true},
			StatusCanceled, "", nil, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ApplyOutcome(tt.sub, tt.renewal, tt.outcome, now, retries)
			if err != nil {
				t.Fatal(err)
			}
			if got.Subscription.Status != tt.wantStatus || got.Subscription.PaidPeriods != tt.wantPaid {
				t.Fatalf("status %s paid %d", got.Subscription.Status, got.Subscription.PaidPeriods)
			}
			gotEvent := ""
			if got.Event != nil {
				gotEvent = got.Event.Type
			}
			if gotEvent != tt.wantEvent {
				t.Fatalf("event %q, want %q", gotEvent, tt.wantEvent)
			}
			if (got.Due == nil) != (tt.wantDue == nil) || (got.Due != nil && (got.Due.Period != tt.wantDue.Period ||
				got.Due.Attempt != tt.wantDue.Attempt || !got.Due.At.Equal(tt.wantDue.At))) {
				t.Fatalf("due %+v, want %+v", got.Due, tt.wantDue)
			}
			wantRenewal := RenewalDeclined
			if tt.outcome.Captured {
				wantRenewal = RenewalCaptured
			}
			if got.RenewalStatus != wantRenewal {
				t.Fatalf("renewal %s", got.RenewalStatus)
			}
		})
	}
}

func TestSettledRenewalIgnoresSecondOutcome(t *testing.T) {
	r := renewal(2, 1)
	r.Status = RenewalCaptured
	if _, err := ApplyOutcome(sub(StatusActive, 2), r, Outcome{Decline: hard}, now, retries); !errors.Is(err, ErrStaleOutcome) {
		t.Fatalf("got %v", err)
	}
}

func TestCancel(t *testing.T) {
	got, err := Cancel(sub(StatusPastDue, 1), ReasonMerchant)
	if err != nil || got.Subscription.Status != StatusCanceled || got.Event.Type != contracts.TypeSubscriptionCanceled {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := Cancel(sub(StatusSuspended, 1), ReasonMerchant); !errors.Is(err, ErrFinal) {
		t.Fatalf("cancel suspended: %v", err)
	}
}
