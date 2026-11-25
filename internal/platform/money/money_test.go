package money

import (
	"encoding/json"
	"errors"
	"math"
	"testing"

	"pgregory.net/rapid"
)

func TestFeeHalfEven(t *testing.T) {
	tests := []struct {
		name         string
		minor        int64
		bps, fixed   int64
		want         int64
		wantCurrency Currency
	}{
		{name: "2.9% + 30 of 10.99", minor: 1099, bps: 290, fixed: 30, want: 32 + 30},
		{name: "tie rounds down to even", minor: 5000, bps: 1, fixed: 0, want: 0}, // 0.5 → 0
		{name: "tie rounds up to even", minor: 15000, bps: 1, fixed: 0, want: 2},  // 1.5 → 2
		{name: "tie 2.5 stays 2", minor: 25000, bps: 1, fixed: 0, want: 2},        // 2.5 → 2
		{name: "above half rounds up", minor: 5001, bps: 1, fixed: 0, want: 1},    // 0.5001 → 1
		{name: "below half rounds down", minor: 4999, bps: 1, fixed: 0, want: 0},  // 0.4999 → 0
		{name: "fee above amount", minor: 10, bps: 290, fixed: 30, want: 30},      // 0.029 → 0, +30
		{name: "zero bps", minor: 1000, bps: 0, fixed: 30, want: 30},
		{name: "JPY has no minor unit", minor: 1000, bps: 290, fixed: 30, want: 29 + 30, wantCurrency: JPY},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cur := USD
			if !tt.wantCurrency.IsZero() {
				cur = tt.wantCurrency
			}
			got, err := Fee(New(tt.minor, cur), tt.bps, tt.fixed)
			if err != nil {
				t.Fatal(err)
			}
			if got != New(tt.want, cur) {
				t.Fatalf("got %v, want %v", got, New(tt.want, cur))
			}
		})
	}
}

func TestFeeOverflow(t *testing.T) {
	if _, err := Fee(New(math.MaxInt64/100, USD), 290, 0); !errors.Is(err, ErrOverflow) {
		t.Fatalf("want ErrOverflow, got %v", err)
	}
	if _, err := Fee(New(1000, USD), 290, math.MaxInt64); !errors.Is(err, ErrOverflow) {
		t.Fatalf("want ErrOverflow on fixed part, got %v", err)
	}
}

func TestFeeNeverExceedsHalfUnitError(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		minor := rapid.Int64Range(0, 1<<40).Draw(t, "minor")
		bps := rapid.Int64Range(0, 10_000).Draw(t, "bps")
		fee, err := Fee(New(minor, USD), bps, 0)
		if err != nil {
			t.Fatal(err)
		}
		// |fee×10000 − minor×bps| ≤ 5000: rounding moves at most half a minor unit.
		diff := fee.Minor*bpsDenominator - minor*bps
		if diff < -bpsDenominator/2 || diff > bpsDenominator/2 {
			t.Fatalf("fee %d too far from exact %d/10000", fee.Minor, minor*bps)
		}
	})
}

func TestArithmetic(t *testing.T) {
	a, b := New(1000, USD), New(250, USD)
	sum, err := a.Add(b)
	if err != nil || sum != New(1250, USD) {
		t.Fatalf("add: %v, %v", sum, err)
	}
	diff, err := a.Sub(b)
	if err != nil || diff != New(750, USD) {
		t.Fatalf("sub: %v, %v", diff, err)
	}
	if c, err := b.Cmp(a); err != nil || c != -1 {
		t.Fatalf("cmp: %d, %v", c, err)
	}
	if _, err := a.Add(New(1, EUR)); !errors.Is(err, ErrCurrencyMismatch) {
		t.Fatalf("add mismatch: %v", err)
	}
	if _, err := a.Cmp(New(1, EUR)); !errors.Is(err, ErrCurrencyMismatch) {
		t.Fatalf("cmp mismatch: %v", err)
	}
	if _, err := New(math.MaxInt64, USD).Add(New(1, USD)); !errors.Is(err, ErrOverflow) {
		t.Fatalf("add overflow: %v", err)
	}
	if _, err := New(0, USD).Sub(New(math.MinInt64, USD)); !errors.Is(err, ErrOverflow) {
		t.Fatalf("sub overflow: %v", err)
	}
}

func TestCurrency(t *testing.T) {
	if _, err := ParseCurrency("XXX"); !errors.Is(err, ErrUnknownCurrency) {
		t.Fatalf("want ErrUnknownCurrency, got %v", err)
	}
	for code, exp := range map[string]int{"USD": 2, "JPY": 0, "KWD": 3} {
		if got := MustCurrency(code).Exponent(); got != exp {
			t.Fatalf("%s exponent %d, want %d", code, got, exp)
		}
	}
}

func TestJSON(t *testing.T) {
	b, err := json.Marshal(New(1099, USD))
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"minor":1099,"currency":"USD"}` {
		t.Fatalf("marshal: %s", b)
	}
	var a Amount
	if err := json.Unmarshal(b, &a); err != nil || a != New(1099, USD) {
		t.Fatalf("round trip: %v, %v", a, err)
	}
	for _, bad := range []string{
		`{"minor":10.5,"currency":"USD"}`,
		`{"minor":"1099","currency":"USD"}`,
		`{"minor":1099,"currency":"usd"}`,
	} {
		if err := json.Unmarshal([]byte(bad), &a); err == nil {
			t.Fatalf("want error for %s", bad)
		}
	}
}
