package banksim

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func newIssuerHarness(t *testing.T) (*Server, harness, *clock) {
	clk := &clock{now: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)}
	sim := New(Config{
		Banks: []string{"bank_a", "bank_b"}, ChargebackDelay: time.Hour, RespondWithin: time.Hour, DecisionDelay: time.Hour,
		PaydayCycle: time.Minute, PaydayJitter: 4 * time.Second, Cooldown: 4 * time.Second, ChallengeTTL: 20 * time.Second,
	}, prometheus.NewRegistry())
	sim.now = clk.Now
	mux := http.NewServeMux()
	sim.Routes(mux)
	return sim, harness{t: t, mux: mux}, clk
}

func (h harness) chargeWith(bank, attempt, pan string, amount int64, threeDS *ThreeDS) ChargeResponse {
	rec := h.do(http.MethodPost, "/banks/"+bank+"/v1/charges", ChargeRequest{
		AttemptID: attempt, Card: Card{PAN: pan}, Amount: money.New(amount, money.EUR), ThreeDS: threeDS,
	})
	var resp ChargeResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		h.t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	return resp
}

func TestPaydayCard(t *testing.T) {
	sim, h, clk := newIssuerHarness(t)
	var pan string
	for i := range 1000 {
		p := cardnum.SimulatorPAN(rangePayday, i)
		if c := sim.paydayCardOf(p); c.income >= 4000 && c.spentPerMil >= 900 {
			pan = p
			break
		}
	}
	if pan == "" {
		t.Fatal("no payday card with a high income and spend")
	}
	card := sim.paydayCardOf(pan)
	_, next := sim.balance(pan, clk.Now())

	clk.Add(next.Sub(clk.Now()) - time.Second)
	if got := h.chargeWith("bank_a", "late", pan, 1500, nil); got.DeclineCode != "insufficient_funds" {
		t.Fatalf("just before payday: %+v", got)
	}
	clk.Add(2 * time.Second)
	if got := h.chargeWith("bank_a", "payday", pan, 1500, nil); got.Status != "approved" {
		t.Fatalf("after payday: %+v", got)
	}
	if bal, _ := sim.balance(pan, clk.Now()); bal > card.income-1500 {
		t.Fatalf("balance %d after a 1500 charge on income %d", bal, card.income)
	}
	if got := h.chargeWith("bank_a", "too_much", pan, card.income, nil); got.DeclineCode != "insufficient_funds" {
		t.Fatalf("over the balance: %+v", got)
	}
	if got := h.chargeWith("bank_a", "payday", pan, 1500, nil); got.Status != "approved" {
		t.Fatalf("repeated attempt must keep its answer: %+v", got)
	}
}

func TestPaydayJitterStaysWithinBound(t *testing.T) {
	sim, _, _ := newIssuerHarness(t)
	broke := 0
	for i := range 1000 {
		c := sim.paydayCardOf(cardnum.SimulatorPAN(rangePayday, i))
		if c.jitter < 0 || c.jitter >= 4*time.Second {
			t.Fatalf("jitter %v", c.jitter)
		}
		if c.income < 1500 {
			broke++
		}
	}
	if broke < 50 || broke > 150 {
		t.Fatalf("%d of 1000 cards cannot pay 1500, want about one in ten", broke)
	}
}

func TestCooldownCard(t *testing.T) {
	_, h, clk := newIssuerHarness(t)
	pan := cardnum.SimulatorPAN(rangeCooldown, 1)
	if got := h.chargeWith("bank_a", "a1", pan, 100, nil); got.DeclineCode != "do_not_honor" {
		t.Fatalf("first: %+v", got)
	}
	if got := h.chargeWith("bank_b", "a2", pan, 100, nil); got.DeclineCode != "do_not_honor" {
		t.Fatalf("other bank during cooldown: %+v", got)
	}
	clk.Add(4 * time.Second)
	if got := h.chargeWith("bank_b", "a3", pan, 100, nil); got.Status != "approved" {
		t.Fatalf("after cooldown: %+v", got)
	}
}

func (h harness) challenge(pan string, amount int64) ChallengeResponse {
	rec := h.do(http.MethodPost, "/acs/v1/challenges", ChallengeRequest{PAN: pan, Amount: money.New(amount, money.EUR), MerchantID: "m"})
	var c ChallengeResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &c); err != nil || rec.Code != http.StatusCreated {
		h.t.Fatalf("challenge: %d %s", rec.Code, rec.Body)
	}
	return c
}

func (h harness) answer(id, otp string) string {
	rec := h.do(http.MethodPost, "/acs/v1/challenges/"+id+"/answer", map[string]string{"otp": otp})
	var c ChallengeResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &c)
	return c.Status
}

func (h harness) otp(id string) string {
	rec := h.do(http.MethodGet, "/v1/test/acs/challenges/"+id+"/otp", nil)
	var body struct{ OTP string }
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return body.OTP
}

func (h harness) challengeStatus(id string) string {
	rec := h.do(http.MethodGet, "/acs/v1/challenges/"+id, nil)
	var c ChallengeResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &c)
	return c.Status
}

func TestSCACardNeeds3DS(t *testing.T) {
	_, h, _ := newIssuerHarness(t)
	pan := cardnum.SimulatorPAN(rangeSCA, 1)
	if got := h.chargeWith("bank_a", "no3ds", pan, 500, nil); got.DeclineCode != "authentication_required" {
		t.Fatalf("without 3DS: %+v", got)
	}

	failed := h.challenge(pan, 500)
	if got := h.answer(failed.ChallengeID, "wrong"); got != ChallengeFailed {
		t.Fatalf("wrong otp: %s", got)
	}
	if got := h.answer(failed.ChallengeID, h.otp(failed.ChallengeID)); got != ChallengeFailed {
		t.Fatalf("a second answer must not change the result: %s", got)
	}
	if got := h.chargeWith("bank_a", "failed3ds", pan, 500, &ThreeDS{ChallengeID: failed.ChallengeID}); got.DeclineCode != "authentication_failed" {
		t.Fatalf("with a failed challenge: %+v", got)
	}

	ok := h.challenge(pan, 500)
	if got := h.answer(ok.ChallengeID, h.otp(ok.ChallengeID)); got != ChallengeAuthenticated {
		t.Fatalf("right otp: %s", got)
	}
	if got := h.chargeWith("bank_a", "other_amount", pan, 501, &ThreeDS{ChallengeID: ok.ChallengeID}); got.DeclineCode != "authentication_failed" {
		t.Fatalf("challenge for another amount: %+v", got)
	}
	if got := h.chargeWith("bank_a", "ok3ds", pan, 500, &ThreeDS{ChallengeID: ok.ChallengeID}); got.Status != "approved" {
		t.Fatalf("authenticated: %+v", got)
	}
	if got := h.chargeWith("bank_b", "reuse", pan, 500, &ThreeDS{ChallengeID: ok.ChallengeID}); got.DeclineCode != "authentication_failed" {
		t.Fatalf("a used challenge on another attempt: %+v", got)
	}
}

func TestChallengeExpires(t *testing.T) {
	_, h, clk := newIssuerHarness(t)
	c := h.challenge(cardnum.SimulatorPAN("00", 1), 500)
	if got := h.challengeStatus(c.ChallengeID); got != ChallengePending {
		t.Fatalf("new: %s", got)
	}
	clk.Add(20 * time.Second)
	if got := h.challengeStatus(c.ChallengeID); got != ChallengeExpired {
		t.Fatalf("after ttl: %s", got)
	}
	if got := h.answer(c.ChallengeID, h.otp(c.ChallengeID)); got != ChallengeExpired {
		t.Fatalf("answer after ttl: %s", got)
	}
}

func TestLiabilityShiftSkipsFraudChargeback(t *testing.T) {
	_, h, clk := newIssuerHarness(t)
	plain := cardnum.SimulatorPAN("06", 1)
	secured := cardnum.SimulatorPAN("06", 2)
	if got := h.chargeWith("bank_a", "plain", plain, 500, nil); got.Status != "approved" {
		t.Fatalf("plain: %+v", got)
	}
	c := h.challenge(secured, 500)
	h.answer(c.ChallengeID, h.otp(c.ChallengeID))
	if got := h.chargeWith("bank_a", "secured", secured, 500, &ThreeDS{ChallengeID: c.ChallengeID}); got.Status != "approved" {
		t.Fatalf("secured: %+v", got)
	}
	clk.Add(2 * time.Hour)
	var opened []string
	for _, n := range h.feed("bank_a", 0).Notices {
		if n.Type == "opened" {
			opened = append(opened, n.AttemptID)
		}
	}
	if len(opened) != 1 || opened[0] != "plain" {
		t.Fatalf("want one chargeback, on the unauthenticated charge, got %v", opened)
	}
}
