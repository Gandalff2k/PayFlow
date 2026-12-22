//go:build integration

package app_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/card/cardtest"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
)

// countingRisk approves and counts its calls.
func countingRisk(calls *atomic.Int32, seen *app.RiskRequest) app.RiskChecker {
	return riskFunc(func(_ context.Context, req app.RiskRequest) (domain.Risk, error) {
		calls.Add(1)
		if seen != nil {
			*seen = req
		}
		return domain.Risk{Decision: domain.RiskApprove}, nil
	})
}

func TestCardSummaryAndFingerprint(t *testing.T) {
	e := setup(t, 0)
	var calls atomic.Int32
	var seen app.RiskRequest
	_, p := chargeOK(t, e.serviceWith(e.banks, countingRisk(&calls, &seen), app.Config{IdempotencyLease: 5 * time.Second}), charge("card", 1000, "tok_ok"))
	if p.Status != domain.StatusCaptured || p.Card != (domain.CardSummary{Last4: "4242", Brand: "visa"}) {
		t.Fatalf("payment: %+v", p)
	}
	if seen.CardFingerprint == "" || seen.CardToken != "tok_ok" {
		t.Fatalf("antifraud got %+v", seen)
	}
}

func TestUnknownTokenIsDeclinedBeforeAntifraud(t *testing.T) {
	e := setup(t, 0)
	var calls atomic.Int32
	resp, p := chargeOK(t, e.serviceWith(e.banks, countingRisk(&calls, nil), app.Config{IdempotencyLease: 5 * time.Second}), charge("missing", 1000, cardtest.MissingToken))
	if resp.Status != http.StatusCreated || p.Status != domain.StatusDeclined || p.Decline.Code != domain.CodeCardNotFound ||
		p.Decline.Category != domain.DeclineHard || len(p.Attempts) != 0 || p.Risk != nil {
		t.Fatalf("payment: %d %+v", resp.Status, p)
	}
	if calls.Load() != 0 {
		t.Fatal("antifraud was asked about a card that does not exist")
	}
	replay, err := e.serviceWith(e.banks, approveAll, app.Config{IdempotencyLease: 5 * time.Second}).Charge(t.Context(), charge("missing", 1000, cardtest.MissingToken))
	if err != nil || replay.Status != http.StatusCreated || replay.Outcome != app.OutcomeReplay {
		t.Fatalf("replay: %+v %v", replay, err)
	}
}

func TestSlowVaultDeclinesSoft(t *testing.T) {
	e := setup(t, 0)
	e.cards = &cardtest.Vault{Fail: func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	var calls atomic.Int32
	start := time.Now()
	_, p := chargeOK(t, e.serviceWith(e.banks, countingRisk(&calls, nil), app.Config{IdempotencyLease: 5 * time.Second, VaultTimeout: 50 * time.Millisecond}), charge("slow-vault", 1000, "tok_ok"))
	if p.Status != domain.StatusDeclined || p.Decline.Code != domain.CodeVaultUnavailable || p.Decline.Category != domain.DeclineSoft || calls.Load() != 0 {
		t.Fatalf("payment: %+v, antifraud calls %d", p, calls.Load())
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("the vault timeout did not hold: %s", took)
	}
	if charges := e.cardCharges(t, "tok_ok"); len(charges) != 0 {
		t.Fatalf("bank charges: %+v", charges)
	}
}

func TestFailoverSendsTheSameCardWithOneVaultCall(t *testing.T) {
	e := setup(t, 0)
	vault := &cardtest.Vault{}
	e.cards = vault
	e.script(t, "tok_fo_card", "do_not_honor", "approved")
	_, p := chargeOK(t, e.service(e.banks, time.Second), charge("fo-card", 1000, "tok_fo_card"))
	if p.Status != domain.StatusCaptured || len(p.Attempts) != 2 {
		t.Fatalf("payment: %+v", p)
	}
	if charges := e.cardCharges(t, "tok_fo_card"); len(charges) != 2 || charges[0].Bank == charges[1].Bank {
		t.Fatalf("both banks must see the card: %+v", charges)
	}
	if vault.Calls() != 1 {
		t.Fatalf("vault calls %d, want 1", vault.Calls())
	}
}

func TestTakeoverDetokenizesAgainAndChargesOnce(t *testing.T) {
	e := setup(t, 0)
	vault := &cardtest.Vault{}
	e.cards = vault
	lease := 300 * time.Millisecond
	req := charge("takeover-card", 1000, "tok_ok")
	if _, err := e.service(e.withBank("bank_a", crashingBank{e.clients["bank_a"]}), lease).Charge(t.Context(), req); !errors.Is(err, errCrash) {
		t.Fatalf("want the crash, got %v", err)
	}
	time.Sleep(lease + 100*time.Millisecond)
	_, p := chargeOK(t, e.service(e.banks, lease), req)
	if p.Status != domain.StatusCaptured {
		t.Fatalf("resumed: %+v", p)
	}
	if vault.Calls() != 2 {
		t.Fatalf("vault calls %d, want 2 (create, then resume)", vault.Calls())
	}
	if charges := e.cardCharges(t, "tok_ok"); len(charges) != 1 || charges[0].Requests != 2 {
		t.Fatalf("bank charges: %+v", charges)
	}
}

func TestTakeoverWithVaultDownLeavesTheAttemptToRecovery(t *testing.T) {
	e := setup(t, 0)
	lease := 300 * time.Millisecond
	req := charge("takeover-down", 1000, "tok_ok")
	if _, err := e.service(e.withBank("bank_a", crashingBank{e.clients["bank_a"]}), lease).Charge(t.Context(), req); !errors.Is(err, errCrash) {
		t.Fatalf("want the crash, got %v", err)
	}
	time.Sleep(lease + 100*time.Millisecond)
	down := e
	down.cards = &cardtest.Vault{Fail: func(context.Context) error { return errors.New("vault down") }}
	if _, err := down.service(e.banks, lease).Charge(t.Context(), req); err == nil {
		t.Fatal("resume without a card must fail")
	}
	svc := e.service(e.banks, lease)
	startRecovery(t, svc, 5*time.Second)
	var p app.PaymentJSON
	if err := e.pool.QueryRow(t.Context(), `SELECT id FROM payment_view`).Scan(&p.ID); err != nil {
		t.Fatal(err)
	}
	if got := waitForPayment(t, svc, p.ID, domain.StatusCaptured); len(got.Attempts) != 1 {
		t.Fatalf("recovered: %+v", got)
	}
	if charges := e.cardCharges(t, "tok_ok"); len(charges) != 1 || charges[0].Requests != 1 {
		t.Fatalf("bank charges: %+v", charges)
	}
}

// A rejected key and a vault error are our faults, not the customer's: they decline soft like an
// outage, so billing retries once they are fixed, and only the metric tells them apart.
func TestVaultFailuresDeclineSoftWithTheirOwnResult(t *testing.T) {
	for result, failure := range map[string]error{
		"rejected":    card.ErrRejected,
		"error":       fmt.Errorf("%w: status 500", card.ErrVaultFailed),
		"unavailable": errors.New("connection refused"),
	} {
		t.Run(result, func(t *testing.T) {
			e := setup(t, 0)
			e.reg = prometheus.NewRegistry()
			e.cards = &cardtest.Vault{Fail: func(context.Context) error { return failure }}
			var calls atomic.Int32
			_, p := chargeOK(t, e.serviceWith(e.banks, countingRisk(&calls, nil), app.Config{IdempotencyLease: 5 * time.Second}), charge("vault-"+result, 1000, "tok_ok"))
			if p.Status != domain.StatusDeclined || p.Decline.Code != domain.CodeVaultUnavailable || p.Decline.Category != domain.DeclineSoft ||
				len(p.Attempts) != 0 || calls.Load() != 0 {
				t.Fatalf("payment: %+v, antifraud calls %d", p, calls.Load())
			}
			if got := vaultCalls(t, e.reg, result); got != 1 {
				t.Fatalf("payments_vault_calls_total{result=%q} = %v, want 1", result, got)
			}
		})
	}
}

// A request cancelled while vault is being asked declines nothing: the key stays in progress and
// a retry after the lease creates the payment.
func TestCancelledRequestDuringDetokenizeDeclinesNothing(t *testing.T) {
	e := setup(t, 0)
	e.reg = prometheus.NewRegistry()
	ctx, cancel := context.WithCancel(t.Context())
	e.cards = &cardtest.Vault{Fail: func(callCtx context.Context) error {
		cancel()
		<-callCtx.Done()
		return callCtx.Err()
	}}
	lease := 300 * time.Millisecond
	req := charge("cancelled", 1000, "tok_ok")
	if _, err := e.service(e.banks, lease).Charge(ctx, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	var payments int
	if err := e.pool.QueryRow(t.Context(), `SELECT count(*) FROM payment_view`).Scan(&payments); err != nil {
		t.Fatal(err)
	}
	if payments != 0 || vaultCalls(t, e.reg, "canceled") != 1 || vaultCalls(t, e.reg, "unavailable") != 0 {
		t.Fatalf("payments %d, canceled %v, unavailable %v", payments, vaultCalls(t, e.reg, "canceled"), vaultCalls(t, e.reg, "unavailable"))
	}
	time.Sleep(lease + 100*time.Millisecond)
	e.cards, e.reg = &cardtest.Vault{}, nil
	if _, p := chargeOK(t, e.service(e.banks, lease), req); p.Status != domain.StatusCaptured {
		t.Fatalf("retry: %+v", p)
	}
}

func vaultCalls(t *testing.T, reg *prometheus.Registry, result string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != "payments_vault_calls_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "result" && l.GetValue() == result {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}
