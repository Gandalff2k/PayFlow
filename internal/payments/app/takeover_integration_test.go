//go:build integration

package app_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/acs"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func refusingBank(name string) *bank.Client {
	return bank.NewClients([]bank.Endpoint{{Name: name, URL: "http://127.0.0.1:1"}}, bankTimeout, prometheus.NewRegistry())[name]
}

// The crashed holder of the key charged the card; the one taking it over cannot call that bank.
// "Not sent" is only true of the second call, so the payment must stay open until the bank says.
func TestTakeoverThatCannotCallTheBankLeavesTheOutcomeToInquiry(t *testing.T) {
	const lease = 1500 * time.Millisecond
	refused := func(e env) (app.Config, map[string]app.Bank) {
		return app.Config{}, e.withBank("bank_a", refusingBank("bank_a"))
	}
	full := func(e env) (app.Config, map[string]app.Bank) {
		guard := app.NewGuard(app.GuardConfig{MaxInFlight: 1}, bankNames, prometheus.NewRegistry())
		if _, ok := guard.AcquireBank("bank_a"); !ok {
			t.Fatal("bank_a's only slot is not free")
		}
		return app.Config{Guard: guard}, e.banks
	}
	for name, tc := range map[string]struct {
		budget  time.Duration
		blocked func(env) (app.Config, map[string]app.Bank)
	}{
		"connection refused, budget spent": {700 * time.Millisecond, refused},
		"connection refused, budget left":  {time.Minute, refused},
		"bulkhead full, budget spent":      {700 * time.Millisecond, full},
		"bulkhead full, budget left":       {time.Minute, full},
	} {
		t.Run(name, func(t *testing.T) {
			e := setup(t, 0)
			req := charge("takeover-blocked", 1000, "tok_ok")
			crashed := e.serviceWithBudget(e.withBank("bank_a", crashingBank{e.clients["bank_a"]}), lease, tc.budget)
			if _, err := crashed.Charge(t.Context(), req); !errors.Is(err, errCrash) {
				t.Fatalf("want the crash, got %v", err)
			}
			time.Sleep(lease + 100*time.Millisecond)

			cfg, banks := tc.blocked(e)
			cfg.IdempotencyLease, cfg.PaymentBudget = lease, tc.budget
			blocked := e.serviceWith(banks, approveAll, cfg)
			resp, p := chargeOK(t, blocked, req)
			if resp.Status != http.StatusAccepted || p.Status != domain.StatusProcessing || len(p.Attempts) != 1 ||
				p.Attempts[0].Bank != "bank_a" || p.Attempts[0].Status != domain.AttemptStatusTimedOut {
				t.Fatalf("takeover: %d %s", resp.Status, resp.Body)
			}
			if n := countChecks(t, e.pool); n != 1 {
				t.Fatalf("%d bank checks, want the inquiry", n)
			}
			if replay, _ := chargeOK(t, blocked, req); replay.Status != http.StatusAccepted || replay.Outcome != app.OutcomeReplay {
				t.Fatalf("replay: %d %q", replay.Status, replay.Outcome)
			}

			healthy := e.service(e.banks, lease)
			startRecovery(t, healthy, 5*time.Second)
			got := waitForPayment(t, healthy, p.ID, domain.StatusCaptured)
			if len(got.Attempts) != 1 {
				t.Fatalf("recovered: %+v", got.Attempts)
			}
			if charges := e.cardCharges(t, "tok_ok"); len(charges) != 1 || charges[0].Bank != "bank_a" || charges[0].Requests != 1 {
				t.Fatalf("bank charges: %+v", charges)
			}
			if n := len(outboxData[contracts.PaymentDeclined](t, e.pool, p.ID, contracts.TypePaymentDeclined)); n != 0 {
				t.Fatalf("%d payment.declined for a charged card", n)
			}
			if n := len(outboxData[contracts.PaymentCaptured](t, e.pool, p.ID, contracts.TypePaymentCaptured)); n != 1 {
				t.Fatalf("%d payment.captured", n)
			}
			if n := countChecks(t, e.pool); n != 0 {
				t.Fatalf("%d bank checks left", n)
			}
		})
	}
}

type silentCrashBank struct{ *bank.Client }

func (silentCrashBank) Charge(context.Context, uuid.UUID, uuid.UUID, card.Card, money.Amount, string) (bank.ChargeResult, error) {
	return bank.ChargeResult{}, errCrash
}

// Only the attempt found in flight may have been sent before; the ones the takeover starts itself
// are new, and a refused connection fails them over as usual.
func TestAttemptsStartedAfterAResumedOneStillFailOver(t *testing.T) {
	e := setup(t, 0)
	const lease = 1500 * time.Millisecond
	req := charge("takeover-then-failover", 1000, "tok_fo")
	e.script(t, "tok_fo", "do_not_honor", "approved")
	crashed := e.serviceWithBudget(e.withBank("bank_a", silentCrashBank{e.clients["bank_a"]}), lease, time.Minute)
	if _, err := crashed.Charge(t.Context(), req); !errors.Is(err, errCrash) {
		t.Fatalf("want the crash, got %v", err)
	}
	time.Sleep(lease + 100*time.Millisecond)

	_, p := chargeOK(t, e.serviceWithBudget(e.withBank("bank_b", refusingBank("bank_b")), lease, time.Minute), req)
	if p.Status != domain.StatusCaptured || len(p.Attempts) != 3 || p.Attempts[1].Bank != "bank_b" ||
		p.Attempts[1].Decline == nil || p.Attempts[1].Decline.Code != domain.CodeBankUnreachable || p.Attempts[2].Bank != "bank_c" {
		t.Fatalf("failover after a resumed attempt: %+v", p)
	}
}

// The charge after a 3DS challenge loads a stored payment too, but its attempt has just been
// started: nothing was sent before.
func TestChargeAfterAChallengeFailsOverFromARefusedConnection(t *testing.T) {
	e := setup3DS(t, time.Minute)
	banks := e.withBank("bank_a", refusingBank("bank_a"))
	svc := e.serviceWith(banks, challengeAll, app.Config{
		IdempotencyLease: 5 * time.Second, ACS: acs.New(e.bankURL, time.Second), ACSTimeout: time.Second,
	})
	resp, err := svc.Charge(t.Context(), customerCharge("3ds_refused", "tok_3ds_refused", "dev_1"))
	if err != nil {
		t.Fatal(err)
	}
	p := requiresAction(t, resp, domain.AuthReasonRisk)
	e.answer(t, p.NextAction.ChallengeID, true)

	_, done := confirm(t, svc, p)
	if done.Status != domain.StatusCaptured || len(done.Attempts) != 2 || done.Attempts[0].Decline == nil ||
		done.Attempts[0].Decline.Code != domain.CodeBankUnreachable || done.Attempts[1].Bank != "bank_b" {
		t.Fatalf("after the challenge: %+v", done)
	}
}
