package banksim

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type harness struct {
	t   *testing.T
	mux *http.ServeMux
}

func newHarness(t *testing.T, cfg Config) harness {
	mux := http.NewServeMux()
	New(cfg, prometheus.NewRegistry()).Routes(mux)
	return harness{t: t, mux: mux}
}

func (h harness) do(method, path string, body any) *httptest.ResponseRecorder {
	b, _ := json.Marshal(body)
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(h.t.Context(), method, path, bytes.NewReader(b)))
	return rec
}

func (h harness) script(pan string, outcomes ...string) {
	if rec := h.do(http.MethodPut, "/v1/test/cards/script", map[string]any{"pan": pan, "outcomes": outcomes}); rec.Code != http.StatusNoContent {
		h.t.Fatalf("set script: %d %s", rec.Code, rec.Body)
	}
}

func (h harness) charge(bank, attempt, pan string) ChargeResponse {
	rec := h.do(http.MethodPost, "/banks/"+bank+"/v1/charges", ChargeRequest{AttemptID: attempt, Card: Card{PAN: pan, ExpMonth: 12, ExpYear: 2030}, Amount: money.New(100, money.USD)})
	var resp ChargeResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		h.t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	return resp
}

func (h harness) inquire(bank, attempt string) (int, string) {
	rec := h.do(http.MethodGet, "/banks/"+bank+"/v1/charges/"+attempt, nil)
	var body struct{ Status string }
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec.Code, body.Status
}

func TestScriptedCardAcrossBanks(t *testing.T) {
	h := newHarness(t, Config{Banks: []string{"bank_a", "bank_b"}})
	sub := cardnum.SimulatorPAN("00", 1)
	h.script(sub, "do_not_honor", "approved", "insufficient_funds")
	got := []string{}
	for _, c := range []struct{ bank, attempt string }{{"bank_a", "a1"}, {"bank_a", "a1"}, {"bank_b", "a2"}, {"bank_a", "a3"}, {"bank_b", "a4"}} {
		r := h.charge(c.bank, c.attempt, sub) // a1 repeated: same result, no step used
		got = append(got, r.Status+"/"+r.DeclineCode)
	}
	want := []string{"declined/do_not_honor", "declined/do_not_honor", "approved/", "declined/insufficient_funds", "declined/insufficient_funds"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("outcomes %v, want %v", got, want)
		}
	}
	if rec := h.do(http.MethodPut, "/v1/test/cards/script", map[string]any{"pan": sub, "outcomes": []string{"maybe"}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown outcome accepted: %d", rec.Code)
	}
	if rec := h.do(http.MethodPost, "/banks/bank_z/v1/charges", ChargeRequest{AttemptID: "x", Card: Card{PAN: sub}, Amount: money.New(1, money.USD)}); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown bank: %d", rec.Code)
	}
}

func TestDownBankDeclinesWithoutUsingTheScript(t *testing.T) {
	h := newHarness(t, Config{Banks: []string{"bank_a", "bank_b"}})
	card := cardnum.SimulatorPAN("00", 2)
	h.script(card, "approved", "stolen_card")
	if rec := h.do(http.MethodPut, "/v1/test/banks/bank_a/mode", map[string]string{"mode": ModeDown}); rec.Code != http.StatusNoContent {
		t.Fatalf("set mode: %d", rec.Code)
	}
	if r := h.charge("bank_a", "a1", card); r.DeclineCode != "processing_error" {
		t.Fatalf("down bank: %+v", r)
	}
	if r := h.charge("bank_b", "a2", card); r.Status != "approved" {
		t.Fatalf("next bank gets the first script step: %+v", r)
	}
}

func TestSlowChargeIsPendingUntilItsDelay(t *testing.T) {
	h := newHarness(t, Config{SlowDelay: 50 * time.Millisecond})
	done := make(chan ChargeResponse)
	go func() { done <- h.charge("bank_a", "a1", cardnum.SimulatorPAN("04", 1)) }()
	time.Sleep(10 * time.Millisecond)
	if _, status := h.inquire("bank_a", "a1"); status != "pending" {
		t.Fatalf("during the delay: %s", status)
	}
	if r := <-done; r.Status != "approved" {
		t.Fatalf("slow charge: %+v", r)
	}
	if _, status := h.inquire("bank_a", "a1"); status != "approved" {
		t.Fatalf("after the delay: %s", status)
	}
}

func TestReversalTombstonesALostCharge(t *testing.T) {
	h := newHarness(t, Config{})
	lost := cardnum.SimulatorPAN("00", 3)
	h.script(lost, "lost", "approved")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	rec := httptest.NewRecorder()
	b, _ := json.Marshal(ChargeRequest{AttemptID: "a1", Card: Card{PAN: lost}, Amount: money.New(100, money.USD)})
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/banks/bank_a/v1/charges", bytes.NewReader(b)))
	if code, _ := h.inquire("bank_a", "a1"); code != http.StatusNotFound {
		t.Fatalf("lost charge known to the bank: %d", code)
	}
	if rec := h.do(http.MethodPost, "/banks/bank_a/v1/reversals", map[string]string{"attempt_id": "a1"}); rec.Code != http.StatusOK {
		t.Fatalf("reverse: %d %s", rec.Code, rec.Body)
	}
	if r := h.charge("bank_a", "a1", lost); r.Status != "declined" || r.DeclineCode != "reversed" {
		t.Fatalf("late original after reversal: %+v", r)
	}
	if _, status := h.inquire("bank_a", "a1"); status != "reversed" {
		t.Fatalf("inquiry after reversal: %s", status)
	}
}

func TestReversalVoidsAnApprovedCharge(t *testing.T) {
	h := newHarness(t, Config{})
	approved := h.charge("bank_a", "a1", "4242424242424242")
	h.do(http.MethodPost, "/banks/bank_a/v1/reversals", map[string]string{"attempt_id": "a1"})
	rec := h.do(http.MethodPost, "/banks/bank_a/v1/refunds", RefundRequest{RefundID: "r1", BankRef: approved.BankRef, Amount: money.New(100, money.USD)})
	var refund RefundResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &refund)
	if refund.Status != "failed" {
		t.Fatalf("refund of a reversed charge: %+v", refund)
	}
	var charges []CardCharge
	_ = json.Unmarshal(h.do(http.MethodPost, "/v1/test/cards/charges", map[string]string{"pan": "4242424242424242"}).Body.Bytes(), &charges)
	if len(charges) != 1 || !charges[0].Reversed {
		t.Fatalf("card charges: %+v", charges)
	}
}

func TestBankProfile(t *testing.T) {
	profiles, err := ParseProfiles("bank_a=do_not_honor:0.1; bank_b=processing_error:0")
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"bank_a", "bank_a=x:2", "bank_a=:0.1", "bank_a=x:y"} {
		if _, err := ParseProfiles(bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
	h := newHarness(t, Config{Banks: []string{"bank_a", "bank_b"}, Profiles: profiles})
	const n = 10_000
	declined := 0
	for i := range n {
		attempt := fmt.Sprint("a", i)
		r := h.charge("bank_a", attempt, cardnum.SimulatorPAN("00", i))
		if r.DeclineCode == "do_not_honor" {
			declined++
			if again := h.charge("bank_a", attempt, cardnum.SimulatorPAN("00", i)); again.DeclineCode != "do_not_honor" {
				t.Fatalf("repeated attempt answered differently: %+v", again)
			}
		}
		if r := h.charge("bank_b", fmt.Sprint("b", i), "4242424242424242"); r.Status != "approved" {
			t.Fatalf("bank_b with rate 0: %+v", r)
		}
	}
	if rate := float64(declined) / n; rate < 0.09 || rate > 0.11 {
		t.Fatalf("bank_a declined %.3f, want about 0.1", rate)
	}
	scripted := cardnum.SimulatorPAN("00", 10_001)
	h.script(scripted, "approved")
	for i := range 200 {
		if r := h.charge("bank_a", fmt.Sprint("s", i), scripted); r.Status != "approved" {
			t.Fatalf("the profile touched a scripted card: %+v", r)
		}
	}
}

func TestOutcomeByPAN(t *testing.T) {
	h := newHarness(t, Config{SlowDelay: time.Millisecond})
	for pan, want := range map[string]ChargeResponse{
		"4242424242424242":            {Status: "approved"},
		"4000000000009995":            {Status: "declined", DeclineCode: "insufficient_funds"},
		"4000000000000002":            {Status: "declined", DeclineCode: "do_not_honor"},
		"4000000000009979":            {Status: "declined", DeclineCode: "stolen_card"},
		cardnum.SimulatorPAN("00", 7): {Status: "approved"},
		cardnum.SimulatorPAN("01", 7): {Status: "declined", DeclineCode: "insufficient_funds"},
		cardnum.SimulatorPAN("02", 7): {Status: "declined", DeclineCode: "do_not_honor"},
		cardnum.SimulatorPAN("03", 7): {Status: "declined", DeclineCode: "stolen_card"},
		cardnum.SimulatorPAN("04", 7): {Status: "approved"},
		cardnum.SimulatorPAN("05", 7): {Status: "declined", DeclineCode: "processing_error"},
		cardnum.SimulatorPAN("99", 7): {Status: "declined", DeclineCode: "do_not_honor"},
		// Outside the range's shape: too short, or a wrong check digit.
		cardnum.WithCheckDigit("99999900123456"):     {Status: "declined", DeclineCode: "do_not_honor"},
		badCheckDigit(cardnum.SimulatorPAN("00", 7)): {Status: "declined", DeclineCode: "do_not_honor"},
		"5555555555554444":                           {Status: "declined", DeclineCode: "do_not_honor"},
	} {
		got := h.charge("bank_a", "attempt_"+pan, pan)
		if got.Status != want.Status || got.DeclineCode != want.DeclineCode {
			t.Errorf("%s: %+v, want %+v", pan, got, want)
		}
	}
}

func badCheckDigit(pan string) string {
	last := pan[len(pan)-1] - '0'
	return pan[:len(pan)-1] + string(rune('0'+(last+1)%10))
}
