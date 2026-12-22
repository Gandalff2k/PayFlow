package domain

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestParseSmartRule(t *testing.T) {
	r, err := ParseSmartRule("insufficient_funds=payday+1d; do_not_honor=12h; *=1d")
	if err != nil {
		t.Fatal(err)
	}
	if got := r.For("insufficient_funds"); !got.AfterPayday || got.Offset != 24*time.Hour {
		t.Fatalf("insufficient_funds: %+v", got)
	}
	if got := r.For("do_not_honor"); got.AfterPayday || got.Offset != 12*time.Hour {
		t.Fatalf("do_not_honor: %+v", got)
	}
	if got := r.For("processing_error"); got.AfterPayday || got.Offset != 24*time.Hour {
		t.Fatalf("default: %+v", got)
	}
	for _, bad := range []string{"insufficient_funds=payday+1d", "*=payday", "x=soon;*=1d", "=1d;*=1d"} {
		if _, err := ParseSmartRule(bad); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
}

func TestPaydays(t *testing.T) {
	month, err := ParsePaydays("month_days:15,1")
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ after, want time.Time }{
		{date(2026, time.January, 3), midnight(2026, time.January, 15)},
		{date(2026, time.January, 15), midnight(2026, time.February, 1)},
		{date(2026, time.December, 20), midnight(2027, time.January, 1)},
	} {
		if got := month.Next(tt.after); !got.Equal(tt.want) {
			t.Errorf("after %v: %v, want %v", tt.after, got, tt.want)
		}
	}
	short, _ := ParsePaydays("month_days:31")
	if got := short.Next(date(2026, time.February, 1)); !got.Equal(midnight(2026, time.February, 28)) {
		t.Errorf("day 31 in February: %v", got)
	}

	every, err := ParsePaydays("every:60s")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1_000_030, 0)
	if got := every.Next(at); !got.Equal(time.Unix(1_000_080, 0)) {
		t.Errorf("every 60s after %v: %v", at, got)
	}
	if got := every.Next(time.Unix(1_000_080, 0)); !got.Equal(time.Unix(1_000_140, 0)) {
		t.Errorf("on a payday the next one is a cycle later: %v", got)
	}
	for _, bad := range []string{"", "weekly:1", "month_days:0", "every:-1s"} {
		if _, err := ParsePaydays(bad); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
}

func TestRetryAt(t *testing.T) {
	rule, _ := ParseSmartRule("insufficient_funds=payday+1h;*=1d")
	paydays, _ := ParsePaydays("month_days:1,15")
	p := Retries{Fixed: RetryPolicy{24 * time.Hour, 72 * time.Hour, 120 * time.Hour}, Smart: rule, Paydays: paydays}
	fixed, smart := sub(StatusActive, 1), sub(StatusActive, 1)
	fixed.RetryStrategy, smart.RetryStrategy = StrategyFixed, StrategySmart
	// Period 2 runs Feb 15 – Mar 15.
	r := Renewal{Period: 2, Attempt: 1}
	declined := date(2026, time.February, 20)

	if at, ok := p.RetryAt(fixed, r, "insufficient_funds", declined); !ok || !at.Equal(declined.Add(24*time.Hour)) {
		t.Errorf("fixed: %v %v", at, ok)
	}
	if at, ok := p.RetryAt(smart, r, "insufficient_funds", declined); !ok || !at.Equal(midnight(2026, time.March, 1).Add(time.Hour)) {
		t.Errorf("smart insufficient_funds: %v %v", at, ok)
	}
	if at, ok := p.RetryAt(smart, r, "do_not_honor", declined); !ok || !at.Equal(declined.Add(24*time.Hour)) {
		t.Errorf("smart other code: %v %v", at, ok)
	}
	lateDecline := time.Date(2026, time.March, 15, 5, 0, 0, 0, time.UTC)
	if at, ok := p.RetryAt(smart, r, "insufficient_funds", lateDecline); !ok || !at.Equal(lateDecline.Add(24*time.Hour)) {
		t.Errorf("payday after the period ends falls back: %v %v", at, ok)
	}
	for _, s := range []Subscription{fixed, smart} {
		if _, ok := p.RetryAt(s, Renewal{Period: 2, Attempt: 4}, "insufficient_funds", declined); ok {
			t.Errorf("%s: attempt 4 must be the last", s.RetryStrategy)
		}
	}
}

func TestAssignAB(t *testing.T) {
	smart := 0
	for range 2000 {
		id := uuid.New()
		s := StrategyAB.Assign(id)
		if s != StrategyAB.Assign(id) {
			t.Fatal("the same id must land in the same group")
		}
		if s == StrategySmart {
			smart++
		}
	}
	if smart < 900 || smart > 1100 {
		t.Fatalf("%d of 2000 smart, want about half", smart)
	}
	if StrategyMode(StrategySmart).Assign(uuid.New()) != StrategySmart {
		t.Fatal("a single-strategy mode assigns that strategy")
	}
}

func midnight(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }
