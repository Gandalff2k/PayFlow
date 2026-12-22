//go:build integration

package app_test

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
)

func customerCharge(key, token, device string) app.ChargeRequest {
	req := charge(key, 1000, token)
	req.Customer = domain.Customer{Email: "c@example.com", IP: "10.1.1.1", DeviceID: device}
	return req
}

func TestFraudDeclineNeverReachesABank(t *testing.T) {
	e := setup(t, 0)
	var seen app.RiskRequest
	decline := riskFunc(func(_ context.Context, req app.RiskRequest) (domain.Risk, error) {
		seen = req
		return domain.Risk{Decision: domain.RiskDecline, Hits: []domain.RuleHit{{Rule: "device_card_velocity", Version: 1}}}, nil
	})
	svc := e.serviceWith(e.banks, decline, app.Config{IdempotencyLease: 5 * time.Second})

	resp, p := chargeOK(t, svc, customerCharge("fraud", "tok_ok_fraud", "dev_1"))
	if resp.Status != http.StatusCreated || p.Status != domain.StatusDeclined || len(p.Attempts) != 0 ||
		p.Decline.Code != domain.CodeFraudSuspected || p.Decline.Category != domain.DeclineHard ||
		p.Risk == nil || len(p.Risk.Hits) == 0 || p.Risk.Hits[0].Rule != "device_card_velocity" {
		t.Fatalf("fraud decline: %d %s", resp.Status, resp.Body)
	}
	if seen.PaymentID != p.ID || seen.Customer.DeviceID != "dev_1" || seen.CardToken != "tok_ok_fraud" {
		t.Fatalf("antifraud saw %+v", seen)
	}
	if charges := e.cardCharges(t, "tok_ok_fraud"); len(charges) != 0 {
		t.Fatalf("a fraud decline reached the bank: %+v", charges)
	}
	declined := outboxData[contracts.PaymentDeclined](t, e.pool, p.ID, contracts.TypePaymentDeclined)
	if len(declined) != 1 || declined[0].Attempts != 0 || declined[0].Decline.Code != domain.CodeFraudSuspected {
		t.Fatalf("payment.declined: %+v", declined)
	}
	if n := countChecks(t, e.pool); n != 0 {
		t.Fatalf("%d bank checks for a payment that never reached a bank", n)
	}
	replay, err := svc.Charge(t.Context(), customerCharge("fraud", "tok_ok_fraud", "dev_1"))
	if err != nil || string(replay.Body) != string(resp.Body) {
		t.Fatalf("replay: %s %v", replay.Body, err)
	}
	other, err := svc.Charge(t.Context(), customerCharge("fraud", "tok_ok_fraud", "dev_2"))
	if err != nil || other.Status != http.StatusUnprocessableEntity {
		t.Fatalf("same key, other customer: %d %v", other.Status, err)
	}
}

func TestFailPolicyWhenAntifraudIsSlow(t *testing.T) {
	e := setup(t, 0)
	slow := riskFunc(func(ctx context.Context, _ app.RiskRequest) (domain.Risk, error) {
		<-ctx.Done()
		return domain.Risk{}, ctx.Err()
	})
	svc := e.serviceWith(e.banks, slow, app.Config{
		IdempotencyLease: 5 * time.Second, RiskTimeout: 20 * time.Millisecond,
		FailClosed: map[string]bool{"m_strict": true},
	})

	_, open := chargeOK(t, svc, charge("open", 1000, "tok_ok"))
	if open.Status != domain.StatusCaptured || open.Risk == nil || !open.Risk.Unavailable || open.Risk.Decision != domain.RiskApprove {
		t.Fatalf("fail-open merchant: %+v %+v", open.Status, open.Risk)
	}
	strict := charge("closed", 1000, "tok_ok")
	strict.MerchantID = "m_strict"
	resp, err := svc.Charge(t.Context(), strict)
	if err != nil {
		t.Fatal(err)
	}
	closed := decode[app.PaymentJSON](t, resp)
	if closed.Status != domain.StatusDeclined || closed.Decline.Code != domain.CodeRiskUnavailable ||
		closed.Decline.Category != domain.DeclineSoft || len(closed.Attempts) != 0 {
		t.Fatalf("fail-closed merchant: %s", resp.Body)
	}
}

var errDied = errorString("process died after the claim")

type errorString string

func (e errorString) Error() string { return string(e) }

// A request dies between the committed claim and the payment's creation: nothing exists but the
// key. A retry after the lease takes it over, asks antifraud again about the same payment id, and
// charges once.
func TestCrashBetweenClaimAndCreate(t *testing.T) {
	e := setup(t, 0)
	lease := 300 * time.Millisecond
	var (
		mu    sync.Mutex
		asked []uuid.UUID
	)
	record := func(req app.RiskRequest) {
		mu.Lock()
		asked = append(asked, req.PaymentID)
		mu.Unlock()
	}
	dying := riskFunc(func(_ context.Context, req app.RiskRequest) (domain.Risk, error) {
		record(req)
		panic(errDied)
	})
	func() {
		defer func() {
			if r := recover(); r != errDied {
				t.Fatalf("want the crash, got %v", r)
			}
		}()
		_, _ = e.serviceWith(e.banks, dying, app.Config{IdempotencyLease: lease}).Charge(t.Context(), charge("crash", 1000, "tok_ok"))
	}()
	var payments int
	if err := e.pool.QueryRow(t.Context(), `SELECT count(*) FROM payment_view`).Scan(&payments); err != nil || payments != 0 {
		t.Fatalf("payments after the crash: %d %v", payments, err)
	}

	healthy := e.serviceWith(e.banks, riskFunc(func(_ context.Context, req app.RiskRequest) (domain.Risk, error) {
		record(req)
		return domain.Risk{Decision: domain.RiskApprove}, nil
	}), app.Config{IdempotencyLease: lease})
	if early, err := healthy.Charge(t.Context(), charge("crash", 1000, "tok_ok")); err != nil || early.Status != http.StatusConflict {
		t.Fatalf("within the lease: %d %v", early.Status, err)
	}
	time.Sleep(lease + 100*time.Millisecond)
	resp, p := chargeOK(t, healthy, charge("crash", 1000, "tok_ok"))
	if resp.Status != http.StatusCreated || p.Status != domain.StatusCaptured {
		t.Fatalf("takeover: %d %s", resp.Status, resp.Body)
	}
	if len(asked) != 2 || asked[0] != p.ID || asked[1] != p.ID {
		t.Fatalf("antifraud asked about %v, want the payment %s twice", asked, p.ID)
	}
	if charges := e.cardCharges(t, "tok_ok"); len(charges) != 1 {
		t.Fatalf("bank charges: %+v", charges)
	}
}

func TestFailoverSwitchPerMerchant(t *testing.T) {
	e := setup(t, 0)
	svc := e.serviceWith(e.banks, approveAll, app.Config{IdempotencyLease: 5 * time.Second, NoFailover: map[string]bool{"m_test": true}})
	e.script(t, "tok_nofo", "do_not_honor", "approved")
	_, p := chargeOK(t, svc, charge("nofo", 1000, "tok_nofo"))
	if p.Status != domain.StatusDeclined || len(p.Attempts) != 1 || p.Decline.Code != "do_not_honor" {
		t.Fatalf("failover disabled: %+v", p)
	}
}
