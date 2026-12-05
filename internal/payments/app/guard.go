package app

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sony/gobreaker/v2"

	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
)

type GuardConfig struct {
	// Breakers off keeps the bulkheads and turns every breaker into a pass-through (the baseline without breakers).
	Breakers bool
	// Window is how far back the failure rate looks, in one-second buckets.
	Window      time.Duration
	MinCalls    uint32
	FailureRate float64
	OpenFor     time.Duration
	// MaxInFlight caps the charges in flight per bank in this replica; 0 is no cap.
	MaxInFlight int
}

// Guard holds the breakers in front of each bank and antifraud, and the bulkhead per bank. Its
// state is this replica's own: each replica sees its dependencies through its own connections.
// One Guard is shared by the API's and the workers' services.
type Guard struct {
	cfg      GuardConfig
	banks    map[string]*gobreaker.TwoStepCircuitBreaker[struct{}]
	risk     *gobreaker.TwoStepCircuitBreaker[struct{}]
	slots    map[string]chan struct{}
	state    *prometheus.GaugeVec
	changes  *prometheus.CounterVec
	skipped  *prometheus.CounterVec
	inFlight *prometheus.GaugeVec
}

var (
	errBankFailed = errors.New("bank failed")
	errCallerGone = errors.New("caller gave up")
)

func NewGuard(cfg GuardConfig, banks []string, reg prometheus.Registerer) *Guard {
	g := &Guard{
		cfg: cfg, banks: map[string]*gobreaker.TwoStepCircuitBreaker[struct{}]{}, slots: map[string]chan struct{}{},
		state: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "payments_breaker_state", Help: "Breaker state per target: 0 closed, 1 half-open, 2 open.",
		}, []string{"target"}),
		changes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payments_breaker_transitions_total", Help: "Breaker state changes per target.",
		}, []string{"target", "to"}),
		skipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payments_bank_skipped_total", Help: "Banks passed over without a call: breaker open or probing, bulkhead full.",
		}, []string{"bank", "reason"}),
		inFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "payments_bank_in_flight", Help: "Charges in flight per bank in this replica.",
		}, []string{"bank"}),
	}
	reg.MustRegister(g.state, g.changes, g.skipped, g.inFlight)
	for _, name := range banks {
		g.banks[name] = g.breaker(name, cfg.Breakers)
		if cfg.MaxInFlight > 0 {
			g.slots[name] = make(chan struct{}, cfg.MaxInFlight)
		}
	}
	// BANK_BREAKERS=off is the baseline without bank breakers; antifraud keeps its breaker.
	g.risk = g.breaker("antifraud", true)
	return g
}

// breaker trips when the window holds at least MinCalls calls and FailureRate of them failed. A
// zero GuardConfig (tests, NewService without a guard) never trips; enforce false keeps a breaker
// counting but never tripping (BANK_BREAKERS=off).
func (g *Guard) breaker(target string, enforce bool) *gobreaker.TwoStepCircuitBreaker[struct{}] {
	g.state.WithLabelValues(target).Set(0)
	return gobreaker.NewTwoStepCircuitBreaker[struct{}](gobreaker.Settings{
		Name:         target,
		MaxRequests:  1,
		Interval:     g.cfg.Window,
		BucketPeriod: time.Second,
		Timeout:      g.cfg.OpenFor,
		ReadyToTrip: func(c gobreaker.Counts) bool {
			// Excluded calls are still in Requests; left there they would water the rate down.
			calls := c.Requests - c.TotalExclusions
			return enforce && g.cfg.MinCalls > 0 && calls >= g.cfg.MinCalls &&
				float64(c.TotalFailures) >= g.cfg.FailureRate*float64(calls)
		},
		IsExcluded: func(err error) bool { return errors.Is(err, errCallerGone) },
		OnStateChange: func(name string, _, to gobreaker.State) {
			g.state.WithLabelValues(name).Set(float64(to))
			g.changes.WithLabelValues(name, to.String()).Inc()
		},
	})
}

// Available says whether a payment should pick the bank now: its breaker lets calls through and
// its bulkhead has room. It reserves nothing; AcquireBank, at the call, decides.
func (g *Guard) Available(bankName string) bool { return g.unavailable(bankName) == "" }

// Skip is Available for a payment choosing a bank: a bank it passes over is counted as skipped.
func (g *Guard) Skip(bankName string) bool {
	reason := g.unavailable(bankName)
	if reason != "" {
		g.skipped.WithLabelValues(bankName, reason).Inc()
	}
	return reason != ""
}

// unavailable is why the bank should not be picked now ("open", "probing", "full"), or "".
func (g *Guard) unavailable(bankName string) string {
	if b, ok := g.banks[bankName]; ok {
		switch b.State() {
		case gobreaker.StateOpen:
			return "open"
		case gobreaker.StateHalfOpen:
			// One probe at a time; the others skip the bank instead of being refused at the call.
			if b.Counts().Requests > 0 {
				return "probing"
			}
		case gobreaker.StateClosed:
		}
	}
	if slots, ok := g.slots[bankName]; ok && len(slots) == cap(slots) {
		return "full"
	}
	return ""
}

// AcquireBank takes a bulkhead slot and the breaker's permission for one charge. done reports
// whether the bank failed and must be called exactly once. ok false: do not call the bank.
func (g *Guard) AcquireBank(bankName string) (done func(failed bool), ok bool) {
	slots, bounded := g.slots[bankName]
	if bounded {
		select {
		case slots <- struct{}{}:
		default:
			g.skipped.WithLabelValues(bankName, "full").Inc()
			return nil, false
		}
	}
	release := func() {
		if bounded {
			<-slots
		}
		g.inFlight.WithLabelValues(bankName).Dec()
	}
	g.inFlight.WithLabelValues(bankName).Inc()
	b, known := g.banks[bankName]
	if !known {
		return func(bool) { release() }, true
	}
	report, err := b.Allow()
	if err != nil {
		release()
		g.skipped.WithLabelValues(bankName, "open").Inc()
		return nil, false
	}
	return func(failed bool) {
		release()
		if failed {
			report(errBankFailed)
		} else {
			report(nil)
		}
	}, true
}

// guarded runs call under done, so the slot and the breaker's permission are given back on every
// path, a panic included (counted as a failure).
func guarded(done func(failed bool), call func() (failed bool)) {
	failed := true
	defer func() { done(failed) }()
	failed = call()
}

// AcquireRisk is the breaker in front of antifraud; ok false means apply the fail policy now. A
// check that failed after caller ended says nothing about antifraud and is left out of the count.
func (g *Guard) AcquireRisk(caller context.Context) (done func(failed bool), ok bool) {
	report, err := g.risk.Allow()
	if err != nil {
		return nil, false
	}
	return func(failed bool) {
		switch {
		case !failed:
			report(nil)
		case caller.Err() != nil:
			report(errCallerGone)
		default:
			report(errBankFailed)
		}
	}, true
}

// bankFailed: the bank, not the issuer, failed the charge. processing_error counts because a bank
// that is down answers it at once (bank-sim's down mode, an acquirer gateway) rather than not at all.
func bankFailed(result bank.ChargeResult, err error) bool {
	if err != nil {
		return true
	}
	return !result.Approved && result.DeclineCode == "processing_error"
}
