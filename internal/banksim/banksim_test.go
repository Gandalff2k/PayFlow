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

func (h harness) script(token string, outcomes ...string) {
	if rec := h.do(http.MethodPut, "/v1/test/cards/"+token+"/script", map[string]any{"outcomes": outcomes}); rec.Code != http.StatusNoContent {
		h.t.Fatalf("set script: %d %s", rec.Code, rec.Body)
	}
}

func (h harness) charge(bank, attempt, token string) ChargeResponse {
	rec := h.do(http.MethodPost, "/banks/"+bank+"/v1/charges", ChargeRequest{AttemptID: attempt, CardToken: token, Amount: money.New(100, money.USD)})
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
	h.script("tok_sub", "do_not_honor", "approved", "insufficient_funds")
	got := []string{}
	for _, c := range []struct{ bank, attempt string }{{"bank_a", "a1"}, {"bank_a", "a1"}, {"bank_b", "a2"}, {"bank_a", "a3"}, {"bank_b", "a4"}} {
		r := h.charge(c.bank, c.attempt, "tok_sub") // a1 repeated: same result, no step used
		got = append(got, r.Status+"/"+r.DeclineCode)
	}
	want := []string{"declined/do_not_honor", "declined/do_not_honor", "approved/", "declined/insufficient_funds", "declined/insufficient_funds"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("outcomes %v, want %v", got, want)
		}
	}
	if rec := h.do(http.MethodPut, "/v1/test/cards/x/script", map[string]any{"outcomes": []string{"maybe"}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown outcome accepted: %d", rec.Code)
	}
	if rec := h.do(http.MethodPost, "/banks/bank_z/v1/charges", ChargeRequest{AttemptID: "x", Amount: money.New(1, money.USD)}); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown bank: %d", rec.Code)
	}
}

func TestDownBankDeclinesWithoutUsingTheScript(t *testing.T) {
	h := newHarness(t, Config{Banks: []string{"bank_a", "bank_b"}})
	h.script("tok_x", "approved", "stolen_card")
	if rec := h.do(http.MethodPut, "/v1/test/banks/bank_a/mode", map[string]string{"mode": ModeDown}); rec.Code != http.StatusNoContent {
		t.Fatalf("set mode: %d", rec.Code)
	}
	if r := h.charge("bank_a", "a1", "tok_x"); r.DeclineCode != "processing_error" {
		t.Fatalf("down bank: %+v", r)
	}
	if r := h.charge("bank_b", "a2", "tok_x"); r.Status != "approved" {
		t.Fatalf("next bank gets the first script step: %+v", r)
	}
}

func TestSlowChargeIsPendingUntilItsDelay(t *testing.T) {
	h := newHarness(t, Config{SlowDelay: 50 * time.Millisecond})
	done := make(chan ChargeResponse)
	go func() { done <- h.charge("bank_a", "a1", "tok_slow") }()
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
	h.script("tok_lost", "lost", "approved")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	rec := httptest.NewRecorder()
	b, _ := json.Marshal(ChargeRequest{AttemptID: "a1", CardToken: "tok_lost", Amount: money.New(100, money.USD)})
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/banks/bank_a/v1/charges", bytes.NewReader(b)))
	if code, _ := h.inquire("bank_a", "a1"); code != http.StatusNotFound {
		t.Fatalf("lost charge known to the bank: %d", code)
	}
	if rec := h.do(http.MethodPost, "/banks/bank_a/v1/reversals", map[string]string{"attempt_id": "a1"}); rec.Code != http.StatusOK {
		t.Fatalf("reverse: %d %s", rec.Code, rec.Body)
	}
	if r := h.charge("bank_a", "a1", "tok_lost"); r.Status != "declined" || r.DeclineCode != "reversed" {
		t.Fatalf("late original after reversal: %+v", r)
	}
	if _, status := h.inquire("bank_a", "a1"); status != "reversed" {
		t.Fatalf("inquiry after reversal: %s", status)
	}
}

func TestReversalVoidsAnApprovedCharge(t *testing.T) {
	h := newHarness(t, Config{})
	approved := h.charge("bank_a", "a1", "tok_ok")
	h.do(http.MethodPost, "/banks/bank_a/v1/reversals", map[string]string{"attempt_id": "a1"})
	rec := h.do(http.MethodPost, "/banks/bank_a/v1/refunds", RefundRequest{RefundID: "r1", BankRef: approved.BankRef, Amount: money.New(100, money.USD)})
	var refund RefundResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &refund)
	if refund.Status != "failed" {
		t.Fatalf("refund of a reversed charge: %+v", refund)
	}
	var charges []CardCharge
	_ = json.Unmarshal(h.do(http.MethodGet, "/v1/test/cards/tok_ok/charges", nil).Body.Bytes(), &charges)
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
		r := h.charge("bank_a", attempt, fmt.Sprint("tok_ok_", i))
		if r.DeclineCode == "do_not_honor" {
			declined++
			if again := h.charge("bank_a", attempt, fmt.Sprint("tok_ok_", i)); again.DeclineCode != "do_not_honor" {
				t.Fatalf("repeated attempt answered differently: %+v", again)
			}
		}
		if r := h.charge("bank_b", fmt.Sprint("b", i), "tok_ok"); r.Status != "approved" {
			t.Fatalf("bank_b with rate 0: %+v", r)
		}
	}
	if rate := float64(declined) / n; rate < 0.09 || rate > 0.11 {
		t.Fatalf("bank_a declined %.3f, want about 0.1", rate)
	}
	h.script("tok_scripted", "approved")
	for i := range 200 {
		if r := h.charge("bank_a", fmt.Sprint("s", i), "tok_scripted"); r.Status != "approved" {
			t.Fatalf("the profile touched a scripted card: %+v", r)
		}
	}
}

func TestTokenFamilies(t *testing.T) {
	h := newHarness(t, Config{})
	for token, want := range map[string]ChargeResponse{
		"tok_ok_c0042":                 {Status: "approved"},
		"tok_insufficient_funds_c0019": {Status: "declined", DeclineCode: "insufficient_funds"},
		"tok_insufficient_funds":       {Status: "declined", DeclineCode: "insufficient_funds"},
		"tok_unknown_family":           {Status: "declined", DeclineCode: "do_not_honor"},
	} {
		got := h.charge("bank_a", "attempt_"+token, token)
		if got.Status != want.Status || got.DeclineCode != want.DeclineCode {
			t.Errorf("%s: %+v, want %+v", token, got, want)
		}
	}
}
