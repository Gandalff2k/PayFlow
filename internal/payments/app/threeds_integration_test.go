//go:build integration

package app_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/banksim"
	"github.com/Gandalff2k/PayFlow/internal/payments/acs"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

var challengeAll = riskFunc(func(context.Context, app.RiskRequest) (domain.Risk, error) {
	return domain.Risk{Decision: domain.RiskChallenge}, nil
})

func setup3DS(t *testing.T, ttl time.Duration) env {
	t.Helper()
	return setupSim(t, banksim.Config{Banks: bankNames, SlowDelay: slowDelay, ChallengeTTL: ttl})
}

func (e env) service3DS(risk app.RiskChecker) *app.Service {
	return e.serviceWith(e.banks, risk, app.Config{
		IdempotencyLease: 5 * time.Second, ACS: acs.New(e.bankURL, time.Second), ACSTimeout: time.Second,
	})
}

// answer is the customer on the challenge page: the right code, or a wrong one.
func (e env) answer(t *testing.T, challengeID string, right bool) {
	t.Helper()
	otp := "000000x"
	if right {
		var body struct{ OTP string }
		e.testCall(t, http.MethodGet, "/v1/test/acs/challenges/"+challengeID+"/otp", nil, &body)
		otp = body.OTP
	}
	e.testCall(t, http.MethodPost, "/acs/v1/challenges/"+challengeID+"/answer", map[string]string{"otp": otp}, nil)
}

func requiresAction(t *testing.T, resp app.Response, reason string) app.PaymentJSON {
	t.Helper()
	p := decode[app.PaymentJSON](t, resp)
	if resp.Status != http.StatusAccepted || p.Status != domain.StatusRequiresAction || p.NextAction == nil ||
		p.NextAction.ChallengeURL == "" || p.ThreeDS == nil || p.ThreeDS.Reason != reason {
		t.Fatalf("want requires_action (%s): %d %s", reason, resp.Status, resp.Body)
	}
	return p
}

func confirm(t *testing.T, svc *app.Service, p app.PaymentJSON) (app.Response, app.PaymentJSON) {
	t.Helper()
	resp, err := svc.Confirm(t.Context(), p.MerchantID, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	return resp, decode[app.PaymentJSON](t, resp)
}

func TestChallengePassedThenConfirmed(t *testing.T) {
	e := setup3DS(t, time.Minute)
	svc := e.service3DS(challengeAll)
	resp, err := svc.Charge(t.Context(), customerCharge("3ds_ok", "tok_3ds_ok", "dev_1"))
	if err != nil {
		t.Fatal(err)
	}
	p := requiresAction(t, resp, domain.AuthReasonRisk)
	if n := len(e.cardCharges(t, "tok_3ds_ok")); n != 0 {
		t.Fatalf("charged %d times before the challenge", n)
	}
	if _, early := confirm(t, svc, p); early.Status != domain.StatusRequiresAction {
		t.Fatalf("confirm before the answer: %s", early.Status)
	}
	if replay, _ := svc.Charge(t.Context(), customerCharge("3ds_ok", "tok_3ds_ok", "dev_1")); replay.Status != http.StatusAccepted {
		t.Fatalf("replay of the create: %d", replay.Status)
	}

	e.answer(t, p.NextAction.ChallengeID, true)
	// Two tabs confirming at once: one charge.
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() { _, _ = svc.Confirm(context.Background(), p.MerchantID, p.ID) })
	}
	wg.Wait()
	_, done := confirm(t, svc, p)
	if done.Status != domain.StatusCaptured || done.ThreeDS.Result != domain.AuthAuthenticated || done.NextAction != nil {
		t.Fatalf("after a pass: %+v", done)
	}
	if n := len(e.cardCharges(t, "tok_3ds_ok")); n != 1 {
		t.Fatalf("want one charge, got %d", n)
	}
}

func TestChallengeFailed(t *testing.T) {
	e := setup3DS(t, time.Minute)
	svc := e.service3DS(challengeAll)
	resp, err := svc.Charge(t.Context(), customerCharge("3ds_bad", "tok_3ds_bad", "dev_1"))
	if err != nil {
		t.Fatal(err)
	}
	p := requiresAction(t, resp, domain.AuthReasonRisk)
	e.answer(t, p.NextAction.ChallengeID, false)
	_, done := confirm(t, svc, p)
	if done.Status != domain.StatusDeclined || done.Decline.Code != domain.CodeAuthenticationFailed || done.Decline.Category != domain.DeclineHard {
		t.Fatalf("after a fail: %+v", done)
	}
	if n := len(e.cardCharges(t, "tok_3ds_bad")); n != 0 {
		t.Fatalf("a failed challenge charged %d times", n)
	}
}

func (e env) runSweep(t *testing.T, svc *app.Service, maxTries int) {
	t.Helper()
	sweep := svc.NewAuthSweep(app.AuthSweepConfig{
		PollInterval: 50 * time.Millisecond, BatchSize: 10, Lease: 5 * time.Second, RetryAfter: 50 * time.Millisecond, MaxTries: maxTries,
	}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _ = sweep.Run(ctx) })
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
}

// downACS is an ACS that never answers; it counts the status requests it got.
type downACS struct{ statusCalls *atomic.Int32 }

func (downACS) Create(context.Context, card.Card, money.Amount, string) (domain.Challenge, error) {
	return domain.Challenge{}, errors.New("acs down")
}

func (a downACS) Status(context.Context, string) (string, error) {
	a.statusCalls.Add(1)
	return "", errors.New("acs down")
}

func TestDeadlineSweep(t *testing.T) {
	e := setup3DS(t, 500*time.Millisecond)
	svc := e.service3DS(challengeAll)
	left, err := svc.Charge(t.Context(), customerCharge("3ds_left", "tok_3ds_left", "dev_1"))
	if err != nil {
		t.Fatal(err)
	}
	gone, err := svc.Charge(t.Context(), customerCharge("3ds_gone", "tok_3ds_gone", "dev_2"))
	if err != nil {
		t.Fatal(err)
	}
	leftP := requiresAction(t, left, domain.AuthReasonRisk)
	goneP := requiresAction(t, gone, domain.AuthReasonRisk)
	// Passed the challenge, then closed the tab: never confirms.
	e.answer(t, goneP.NextAction.ChallengeID, true)

	e.runSweep(t, svc, 5)

	abandoned := waitForPayment(t, svc, leftP.ID, domain.StatusDeclined)
	if abandoned.Decline.Code != domain.CodeAuthenticationAbandoned || abandoned.Decline.Category != domain.DeclineSoft {
		t.Fatalf("left on the challenge: %+v", abandoned.Decline)
	}
	charged := waitForPayment(t, svc, goneP.ID, domain.StatusCaptured)
	if charged.ThreeDS.Result != domain.AuthAuthenticated {
		t.Fatalf("passed without confirming: %+v", charged.ThreeDS)
	}
	var rows int
	if err := e.pool.QueryRow(t.Context(), `SELECT count(*) FROM auth_checks`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("auth checks left: %d %v", rows, err)
	}
}

func TestIssuerStepUp(t *testing.T) {
	e := setup3DS(t, time.Minute)
	svc := e.service3DS(approveAll)
	resp, err := svc.Charge(t.Context(), customerCharge("sca", "tok_sca", "dev_1"))
	if err != nil {
		t.Fatal(err)
	}
	p := requiresAction(t, resp, domain.AuthReasonIssuer)
	if len(p.Attempts) != 1 || p.Attempts[0].Decline.Code != domain.CodeAuthenticationRequired {
		t.Fatalf("the issuer's decline must stay one attempt, with no failover: %+v", p.Attempts)
	}
	e.answer(t, p.NextAction.ChallengeID, true)
	if _, done := confirm(t, svc, p); done.Status != domain.StatusCaptured {
		t.Fatalf("after the step-up: %+v", done)
	}

	mit := charge("sca_mit", 1000, "tok_sca")
	mit.Initiator = domain.InitiatorMerchant
	resp, err = svc.Charge(t.Context(), mit)
	if err != nil {
		t.Fatal(err)
	}
	if got := decode[app.PaymentJSON](t, resp); got.Status != domain.StatusDeclined || got.Decline.Code != domain.CodeAuthenticationRequired ||
		got.Decline.Category != domain.DeclineHard {
		t.Fatalf("a renewal cannot step up: %s", resp.Body)
	}
}

func TestRenewalIsNeverChallenged(t *testing.T) {
	e := setup3DS(t, time.Minute)
	svc := e.service3DS(challengeAll)
	mit := charge("mit", 1000, "tok_mit")
	mit.Initiator = domain.InitiatorMerchant
	resp, err := svc.Charge(t.Context(), mit)
	if err != nil {
		t.Fatal(err)
	}
	if got := decode[app.PaymentJSON](t, resp); got.Status != domain.StatusCaptured || got.ThreeDS != nil {
		t.Fatalf("renewal: %s", resp.Body)
	}
}

func TestChallengeWithoutACSDeclines(t *testing.T) {
	e := setup3DS(t, time.Minute)
	svc := e.serviceWith(e.banks, challengeAll, app.Config{IdempotencyLease: 5 * time.Second})
	resp, err := svc.Charge(t.Context(), customerCharge("no_acs", "tok_no_acs", "dev_1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := decode[app.PaymentJSON](t, resp); got.Status != domain.StatusDeclined || got.Decline.Code != domain.CodeAuthenticationUnavailable {
		t.Fatalf("no ACS: %s", resp.Body)
	}
}

func TestSweepGivesUpWhenTheACSNeverAnswers(t *testing.T) {
	e := setup3DS(t, 200*time.Millisecond)
	resp, err := e.service3DS(challengeAll).Charge(t.Context(), customerCharge("3ds_acs_down", "tok_3ds_acs_down", "dev_1"))
	if err != nil {
		t.Fatal(err)
	}
	p := requiresAction(t, resp, domain.AuthReasonRisk)
	e.answer(t, p.NextAction.ChallengeID, true)

	calls := &atomic.Int32{}
	down := e.serviceWith(e.banks, challengeAll, app.Config{IdempotencyLease: 5 * time.Second, ACS: downACS{statusCalls: calls}, ACSTimeout: time.Second})
	const maxTries = 3
	e.runSweep(t, down, maxTries)
	declined := waitForPayment(t, down, p.ID, domain.StatusDeclined)
	if declined.Decline.Code != domain.CodeAuthenticationAbandoned || declined.Decline.Category != domain.DeclineSoft {
		t.Fatalf("no answer from the ACS: %+v", declined.Decline)
	}
	if n := calls.Load(); n != maxTries {
		t.Fatalf("asked the ACS %d times, want %d", n, maxTries)
	}
	if n := len(e.cardCharges(t, "tok_3ds_acs_down")); n != 0 {
		t.Fatalf("charged %d times without a result from the ACS", n)
	}
}

func TestSweepAndConfirmRace(t *testing.T) {
	e := setup3DS(t, 300*time.Millisecond)
	svc := e.service3DS(challengeAll)
	resp, err := svc.Charge(t.Context(), customerCharge("3ds_race", "tok_3ds_race", "dev_1"))
	if err != nil {
		t.Fatal(err)
	}
	p := requiresAction(t, resp, domain.AuthReasonRisk)
	e.answer(t, p.NextAction.ChallengeID, true)
	time.Sleep(time.Until(p.NextAction.ExpiresAt))

	// The customer comes back just as the deadline sweep picks the payment up.
	e.runSweep(t, e.service3DS(challengeAll), 5)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() { _, _ = svc.Confirm(context.Background(), p.MerchantID, p.ID) })
	}
	wg.Wait()
	done := waitForPayment(t, svc, p.ID, domain.StatusCaptured)
	if done.ThreeDS.Result != domain.AuthAuthenticated {
		t.Fatalf("after the race: %+v", done.ThreeDS)
	}
	if n := len(e.cardCharges(t, "tok_3ds_race")); n != 1 {
		t.Fatalf("want one charge, got %d", n)
	}
}

func TestRestartWhileWaitingForTheCustomer(t *testing.T) {
	e := setup3DS(t, time.Minute)
	resp, err := e.service3DS(challengeAll).Charge(t.Context(), customerCharge("3ds_restart", "tok_3ds_restart", "dev_1"))
	if err != nil {
		t.Fatal(err)
	}
	p := requiresAction(t, resp, domain.AuthReasonRisk)
	e.answer(t, p.NextAction.ChallengeID, true)

	// A new process: nothing of the first one survives but the database.
	restarted := e.service3DS(challengeAll)
	if _, done := confirm(t, restarted, p); done.Status != domain.StatusCaptured {
		t.Fatalf("confirm after a restart: %+v", done)
	}
	if n := len(e.cardCharges(t, "tok_3ds_restart")); n != 1 {
		t.Fatalf("want one charge, got %d", n)
	}
}

func TestIssuerStepUpWithoutACS(t *testing.T) {
	e := setup3DS(t, time.Minute)
	svc := e.serviceWith(e.banks, approveAll, app.Config{
		IdempotencyLease: 5 * time.Second, ACS: downACS{statusCalls: &atomic.Int32{}}, ACSTimeout: time.Second,
	})
	resp, err := svc.Charge(t.Context(), customerCharge("sca_no_acs", "tok_sca", "dev_1"))
	if err != nil {
		t.Fatal(err)
	}
	got := decode[app.PaymentJSON](t, resp)
	if got.Status != domain.StatusDeclined || got.Decline.Code != domain.CodeAuthenticationUnavailable || got.Decline.Category != domain.DeclineSoft {
		t.Fatalf("a step-up the ACS cannot start: %s", resp.Body)
	}
	if len(got.Attempts) != 1 || got.Attempts[0].Decline.Code != domain.CodeAuthenticationRequired {
		t.Fatalf("the issuer's demand must stay one attempt, with no failover: %+v", got.Attempts)
	}
}
