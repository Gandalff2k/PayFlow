//go:build integration

package app_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func guarded(e env, risk app.RiskChecker, banks map[string]app.Bank, gc app.GuardConfig) *app.Service {
	guard := app.NewGuard(gc, bankNames, prometheus.NewRegistry())
	return e.serviceWith(banks, risk, app.Config{IdempotencyLease: 5 * time.Second, Guard: guard})
}

var testGuard = app.GuardConfig{Breakers: true, Window: 10 * time.Second, MinCalls: 4, FailureRate: 0.5, OpenFor: 700 * time.Millisecond}

func attemptBanks(p app.PaymentJSON) []string {
	var out []string
	for _, a := range p.Attempts {
		out = append(out, a.Bank)
	}
	return out
}

func TestBreakerSkipsADownBankAndProbesItBack(t *testing.T) {
	e := setup(t, 0)
	svc := guarded(e, approveAll, e.banks, testGuard)
	e.setMode(t, "bank_a", "down")
	pay := func(key string) app.PaymentJSON {
		t.Helper()
		return decode[app.PaymentJSON](t, mustCharge(t, svc, charge(key, 1000, "tok_ok")))
	}
	for i := range 4 {
		if p := pay(fmt.Sprint("fail-", i)); p.Status != domain.StatusCaptured || fmt.Sprint(attemptBanks(p)) != "[bank_a bank_b]" {
			t.Fatalf("failover %d: %s %v", i, p.Status, attemptBanks(p))
		}
	}
	// Four processing_error answers out of four: the breaker is open, and bank_a gets no attempt.
	if p := pay("skip"); p.Status != domain.StatusCaptured || fmt.Sprint(attemptBanks(p)) != "[bank_b]" {
		t.Fatalf("open breaker: %s %v", p.Status, attemptBanks(p))
	}
	e.setMode(t, "bank_a", "normal")
	time.Sleep(testGuard.OpenFor + 100*time.Millisecond)
	// Half-open: the next payment is the probe; it passes, and the breaker closes.
	for _, key := range []string{"probe", "closed"} {
		if p := pay(key); fmt.Sprint(attemptBanks(p)) != "[bank_a]" {
			t.Fatalf("%s: %v", key, attemptBanks(p))
		}
	}
}

func TestEveryBankOpenDeclinesWithoutACall(t *testing.T) {
	e := setup(t, 0)
	svc := guarded(e, approveAll, e.banks, testGuard)
	for _, b := range bankNames {
		e.setMode(t, b, "down")
	}
	for i := range 4 {
		mustCharge(t, svc, charge(fmt.Sprint("down-", i), 1000, "tok_ok"))
	}
	before := len(e.cardCharges(t, "tok_ok"))
	p := decode[app.PaymentJSON](t, mustCharge(t, svc, charge("none", 1000, "tok_ok")))
	if p.Status != domain.StatusDeclined || len(p.Attempts) != 0 || p.Decline == nil ||
		p.Decline.Code != domain.CodeProcessingError || p.Decline.Category != domain.DeclineSoft || p.Decline.Bank != "" {
		t.Fatalf("every bank open: %+v", p)
	}
	if after := len(e.cardCharges(t, "tok_ok")); after != before {
		t.Fatalf("a bank was called: %d → %d charges", before, after)
	}
}

func TestIssuerDeclinesDoNotOpenTheBreaker(t *testing.T) {
	e := setup(t, 0)
	svc := guarded(e, approveAll, e.banks, testGuard)
	for i := range 6 {
		e.script(t, "tok_ok", "insufficient_funds")
		mustCharge(t, svc, charge(fmt.Sprint("nsf-", i), 1000, "tok_ok"))
	}
	if p := decode[app.PaymentJSON](t, mustCharge(t, svc, charge("after", 1000, "tok_ok"))); fmt.Sprint(attemptBanks(p)) != "[bank_a]" {
		t.Fatalf("issuer declines opened the breaker: %v", attemptBanks(p))
	}
}

// heldBank holds every charge until released, like a bank that answers slowly.
type heldBank struct {
	app.Bank
	entered chan struct{}
	release chan struct{}
}

func (b heldBank) Charge(ctx context.Context, attemptID, paymentID uuid.UUID, c card.Card, amount money.Amount, threeDS string) (bank.ChargeResult, error) {
	b.entered <- struct{}{}
	<-b.release
	return b.Bank.Charge(ctx, attemptID, paymentID, c, amount, threeDS)
}

func TestFullBulkheadSendsTheNextPaymentToAnotherBank(t *testing.T) {
	e := setup(t, 0)
	slow := heldBank{Bank: e.banks["bank_a"], entered: make(chan struct{}, 1), release: make(chan struct{})}
	gc := testGuard
	gc.MaxInFlight = 1
	svc := guarded(e, approveAll, e.withBank("bank_a", slow), gc)
	var wg sync.WaitGroup
	var first app.PaymentJSON
	wg.Go(func() { first = decode[app.PaymentJSON](t, mustCharge(t, svc, charge("held", 1000, "tok_ok"))) })
	<-slow.entered
	second := decode[app.PaymentJSON](t, mustCharge(t, svc, charge("overflow", 1000, "tok_ok")))
	close(slow.release)
	wg.Wait()
	if fmt.Sprint(attemptBanks(first)) != "[bank_a]" || fmt.Sprint(attemptBanks(second)) != "[bank_b]" || second.Status != domain.StatusCaptured {
		t.Fatalf("held %v, overflow %s %v", attemptBanks(first), second.Status, attemptBanks(second))
	}
}

func TestRiskBreakerAppliesThePolicyWithoutWaiting(t *testing.T) {
	e := setup(t, 0)
	var calls atomic.Int32
	down := riskFunc(func(ctx context.Context, _ app.RiskRequest) (domain.Risk, error) {
		calls.Add(1)
		<-ctx.Done()
		return domain.Risk{}, errors.New("antifraud down")
	})
	svc := guarded(e, down, e.banks, testGuard)
	for i := range 4 {
		mustCharge(t, svc, charge(fmt.Sprint("r-", i), 1000, "tok_ok"))
	}
	start := time.Now()
	p := decode[app.PaymentJSON](t, mustCharge(t, svc, charge("fast", 1000, "tok_ok")))
	if calls.Load() != 4 || p.Risk == nil || !p.Risk.Unavailable || p.Status != domain.StatusCaptured {
		t.Fatalf("calls %d, payment %+v", calls.Load(), p)
	}
	if took := time.Since(start); took > 40*time.Millisecond {
		t.Fatalf("open breaker still waited: %s", took)
	}
}

func TestRefundsIgnoreAnOpenBreaker(t *testing.T) {
	e := setup(t, 0)
	svc := guarded(e, approveAll, e.banks, testGuard)
	paid := decode[app.PaymentJSON](t, mustCharge(t, svc, charge("before", 1000, "tok_ok")))
	if fmt.Sprint(attemptBanks(paid)) != "[bank_a]" {
		t.Fatalf("charged at %v", attemptBanks(paid))
	}
	e.setMode(t, "bank_a", "down")
	for i := range 4 {
		mustCharge(t, svc, charge(fmt.Sprint("open-", i), 1000, "tok_ok"))
	}
	e.setMode(t, "bank_a", "normal")
	// bank_a's breaker is open now, but the refund of a payment it captured must still go there.
	resp, err := svc.Refund(t.Context(), app.RefundRequest{MerchantID: "m_test", IdempotencyKey: "rf-open", PaymentID: paid.ID})
	if err != nil {
		t.Fatal(err)
	}
	if r := decode[app.RefundJSON](t, resp); r.Status != domain.RefundStatusCompleted {
		t.Fatalf("refund with bank_a's breaker open: %d %s", resp.Status, resp.Body)
	}
	if p := decode[app.PaymentJSON](t, mustCharge(t, svc, charge("still-open", 1000, "tok_ok"))); fmt.Sprint(attemptBanks(p)) != "[bank_b]" {
		t.Fatalf("breaker should still be open: %v", attemptBanks(p))
	}
}

// Clients that hang up while antifraud is being asked say nothing about antifraud: were they
// counted, they would open the breaker and send fail-open merchants' payments through unchecked.
func TestRequestsCancelledDuringTheRiskCheckDoNotOpenTheBreaker(t *testing.T) {
	e := setup(t, 0)
	var (
		calls  atomic.Int32
		hangUp context.CancelFunc
	)
	risk := riskFunc(func(ctx context.Context, _ app.RiskRequest) (domain.Risk, error) {
		calls.Add(1)
		if hangUp != nil {
			hangUp()
			<-ctx.Done()
			return domain.Risk{}, ctx.Err()
		}
		return domain.Risk{Decision: domain.RiskApprove}, nil
	})
	svc := guarded(e, risk, e.banks, testGuard)
	for i := range 2 * int(testGuard.MinCalls) {
		ctx, cancel := context.WithCancel(t.Context())
		hangUp = cancel
		if _, err := svc.Charge(ctx, charge(fmt.Sprint("gone-", i), 1000, "tok_ok")); !errors.Is(err, context.Canceled) {
			t.Fatalf("hung-up request %d: %v", i, err)
		}
	}
	hangUp = nil
	p := decode[app.PaymentJSON](t, mustCharge(t, svc, charge("stayed", 1000, "tok_ok")))
	if int64(calls.Load()) != int64(2*testGuard.MinCalls)+1 || p.Risk == nil || p.Risk.Unavailable {
		t.Fatalf("antifraud asked %d times, payment's risk %+v", calls.Load(), p.Risk)
	}
}
