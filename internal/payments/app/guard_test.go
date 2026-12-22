package app

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sony/gobreaker/v2"

	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
)

func TestBankFailedCountsOnlyTheBanksOwnFailures(t *testing.T) {
	for name, tc := range map[string]struct {
		result bank.ChargeResult
		err    error
		want   bool
	}{
		"approved":            {bank.ChargeResult{Approved: true}, nil, false},
		"insufficient_funds":  {bank.ChargeResult{DeclineCode: "insufficient_funds"}, nil, false},
		"do_not_honor":        {bank.ChargeResult{DeclineCode: "do_not_honor"}, nil, false},
		"authentication":      {bank.ChargeResult{DeclineCode: "authentication_required"}, nil, false},
		"processing_error":    {bank.ChargeResult{DeclineCode: "processing_error"}, nil, true},
		"connection refused":  {bank.ChargeResult{}, fmt.Errorf("%w: dial", bank.ErrNotSent), true},
		"timeout or 5xx":      {bank.ChargeResult{}, fmt.Errorf("%w: 503", bank.ErrOutcomeUnknown), true},
		"anything else fails": {bank.ChargeResult{}, errors.New("boom"), true},
	} {
		if got := bankFailed(tc.result, tc.err); got != tc.want {
			t.Errorf("%s: failed = %v, want %v", name, got, tc.want)
		}
	}
}

func testGuard(cfg GuardConfig) *Guard {
	return NewGuard(cfg, []string{"bank_a"}, prometheus.NewRegistry())
}

func TestBulkheadSlotComesBackOnEveryPath(t *testing.T) {
	g := testGuard(GuardConfig{MaxInFlight: 1})
	done, ok := g.AcquireBank("bank_a")
	if !ok || g.Available("bank_a") {
		t.Fatalf("first charge: ok %v, still available %v", ok, g.Available("bank_a"))
	}
	if _, ok = g.AcquireBank("bank_a"); ok {
		t.Fatal("a full bulkhead let a second charge in")
	}
	func() {
		defer func() { _ = recover() }()
		guarded(done, func() bool { panic("bank client panicked") })
	}()
	if !g.Available("bank_a") {
		t.Fatal("the slot was not given back after a panic")
	}
	done, ok = g.AcquireBank("bank_a")
	if !ok {
		t.Fatal("slot lost")
	}
	guarded(done, func() bool { return true })
	if !g.Available("bank_a") {
		t.Fatal("the slot was not given back after a failure")
	}
}

func TestHalfOpenSendsOneProbeAndSkipsTheRest(t *testing.T) {
	g := testGuard(GuardConfig{Breakers: true, Window: 10 * time.Second, MinCalls: 2, FailureRate: 0.5, OpenFor: 50 * time.Millisecond})
	for range 2 {
		done, ok := g.AcquireBank("bank_a")
		if !ok {
			t.Fatal("closed breaker refused")
		}
		done(true)
	}
	if g.Available("bank_a") {
		t.Fatal("breaker did not open after 2 failures of 2")
	}
	time.Sleep(60 * time.Millisecond)
	if !g.Available("bank_a") {
		t.Fatal("half-open breaker offers no probe")
	}
	probe, ok := g.AcquireBank("bank_a")
	if !ok {
		t.Fatal("probe refused")
	}
	if g.Available("bank_a") {
		t.Fatal("a second payment would pick the bank while the probe is in flight")
	}
	probe(false)
	if !g.Available("bank_a") {
		t.Fatal("a passed probe did not close the breaker")
	}
}

func TestZeroConfigAndBreakersOffNeverTrip(t *testing.T) {
	for name, cfg := range map[string]GuardConfig{
		"zero": {},
		"off":  {Breakers: false, Window: 10 * time.Second, MinCalls: 1, FailureRate: 0.1, OpenFor: time.Minute},
	} {
		g := testGuard(cfg)
		for range 20 {
			done, ok := g.AcquireBank("bank_a")
			if !ok {
				t.Fatalf("%s: bank refused", name)
			}
			done(true)
		}
		if !g.Available("bank_a") {
			t.Fatalf("%s: bank breaker tripped", name)
		}
	}
	// The antifraud breaker does not follow BANK_BREAKERS.
	g := testGuard(GuardConfig{Breakers: false, Window: 10 * time.Second, MinCalls: 2, FailureRate: 0.5, OpenFor: time.Minute})
	for range 2 {
		done, ok := g.AcquireRisk(t.Context())
		if !ok {
			t.Fatal("risk refused early")
		}
		done(true)
	}
	if _, ok := g.AcquireRisk(t.Context()); ok {
		t.Fatal("antifraud breaker did not open with bank breakers off")
	}
}

// A check that fails after its caller gave up is neither a success nor a failure of antifraud.
func TestAbandonedRiskChecksAreNotCounted(t *testing.T) {
	cfg := GuardConfig{Window: 10 * time.Second, MinCalls: 4, FailureRate: 0.5, OpenFor: 50 * time.Millisecond}
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	report := func(g *Guard, caller context.Context, failed bool) {
		t.Helper()
		done, ok := g.AcquireRisk(caller)
		if !ok {
			t.Fatal("breaker refused")
		}
		done(failed)
	}
	open := func(g *Guard) bool { return g.risk.State() == gobreaker.StateOpen }

	g := testGuard(cfg)
	for range 20 {
		report(g, gone, true)
	}
	for range 3 {
		report(g, t.Context(), true)
	}
	if open(g) {
		t.Fatal("tripped on 3 counted calls, under MinCalls")
	}
	report(g, t.Context(), true)
	if !open(g) {
		t.Fatal("abandoned checks watered down 4 failures of 4")
	}

	// An abandoned probe leaves the half-open breaker waiting for a real one.
	time.Sleep(cfg.OpenFor + 10*time.Millisecond)
	report(g, gone, true)
	if state := g.risk.State(); state != gobreaker.StateHalfOpen {
		t.Fatalf("after an abandoned probe: %s", state)
	}
	report(g, t.Context(), false)
	if state := g.risk.State(); state != gobreaker.StateClosed {
		t.Fatalf("after a passed probe: %s", state)
	}
}
