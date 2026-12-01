package banksim

import (
	"encoding/json"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Add(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func newTimedHarness(t *testing.T) (harness, *clock) {
	clk := &clock{now: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)}
	sim := New(Config{
		Banks: []string{"bank_a", "bank_b"}, ChargebackDelay: time.Hour, RespondWithin: 7 * 24 * time.Hour, DecisionDelay: 3 * 24 * time.Hour,
	}, prometheus.NewRegistry())
	sim.now = clk.Now
	mux := http.NewServeMux()
	sim.Routes(mux)
	return harness{t: t, mux: mux}, clk
}

func (h harness) feed(bank string, after int) Feed {
	rec := h.do(http.MethodGet, "/banks/"+bank+"/v1/disputes/notices?after="+strconv.Itoa(after), nil)
	var f Feed
	if err := json.Unmarshal(rec.Body.Bytes(), &f); err != nil {
		h.t.Fatalf("feed: %d %s", rec.Code, rec.Body)
	}
	return f
}

func (h harness) chargeRef(bank, attempt, pan, ref string) ChargeResponse {
	rec := h.do(http.MethodPost, "/banks/"+bank+"/v1/charges", ChargeRequest{AttemptID: attempt, Card: Card{PAN: pan}, Amount: money.New(1000, money.USD), Reference: ref})
	var resp ChargeResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	return resp
}

func (h harness) respondTo(bank, caseID, action string) int {
	return h.do(http.MethodPost, "/banks/"+bank+"/v1/disputes/"+caseID+"/response", DisputeResponse{Action: action}).Code
}

func TestRangeCardsAreDisputedAfterTheDelay(t *testing.T) {
	h, clk := newTimedHarness(t)
	h.chargeRef("bank_a", "a1", cardnum.SimulatorPAN("06", 1), "pay_1")
	h.chargeRef("bank_a", "a2", cardnum.SimulatorPAN("07", 1), "pay_2")
	h.chargeRef("bank_a", "a3", cardnum.SimulatorPAN("00", 1), "pay_3")
	if f := h.feed("bank_a", 0); len(f.Notices) != 0 {
		t.Fatalf("before the delay: %+v", f.Notices)
	}
	clk.Add(time.Hour)
	f := h.feed("bank_a", 0)
	if len(f.Notices) != 2 {
		t.Fatalf("after the delay: %+v", f.Notices)
	}
	byRef := map[string]Notice{}
	for i, n := range f.Notices {
		if n.Seq != i+1 || n.Type != NoticeOpened || n.Amount == nil || n.Amount.Minor != 1000 || n.RespondBy == nil {
			t.Fatalf("notice %d: %+v", i, n)
		}
		byRef[n.Reference] = n
	}
	if byRef["pay_1"].Reason != "fraudulent" || byRef["pay_2"].Reason != "product_not_received" {
		t.Fatalf("reasons: %+v", byRef)
	}
	if f2 := h.feed("bank_a", 2); len(f2.Notices) != 0 || f2.Epoch != f.Epoch {
		t.Fatalf("after the cursor: %+v", f2)
	}
	if f := h.feed("bank_b", 0); len(f.Notices) != 0 {
		t.Fatalf("other bank: %+v", f.Notices)
	}

	// Contested: 06 loses, 07 wins, after the decision delay.
	if code := h.respondTo("bank_a", byRef["pay_1"].CaseID, ActionContest); code != http.StatusOK {
		t.Fatalf("contest: %d", code)
	}
	if code := h.respondTo("bank_a", byRef["pay_2"].CaseID, ActionContest); code != http.StatusOK {
		t.Fatalf("contest: %d", code)
	}
	if code := h.respondTo("bank_a", byRef["pay_2"].CaseID, ActionContest); code != http.StatusOK {
		t.Fatalf("repeat: %d", code)
	}
	if code := h.respondTo("bank_a", byRef["pay_2"].CaseID, ActionAccept); code != http.StatusConflict {
		t.Fatalf("other action after contest: %d", code)
	}
	clk.Add(3 * 24 * time.Hour)
	outcomes := map[string]string{}
	for _, n := range h.feed("bank_a", 2).Notices {
		outcomes[n.CaseID] = n.Outcome
	}
	if outcomes[byRef["pay_1"].CaseID] != OutcomeLost || outcomes[byRef["pay_2"].CaseID] != OutcomeWon {
		t.Fatalf("outcomes: %+v", outcomes)
	}
}

func TestRefundedAndReversedChargesAreNotDisputed(t *testing.T) {
	h, clk := newTimedHarness(t)
	full := h.chargeRef("bank_a", "a1", cardnum.SimulatorPAN("06", 2), "pay_1")
	h.do(http.MethodPost, "/banks/bank_a/v1/refunds", RefundRequest{RefundID: "r1", BankRef: full.BankRef, Amount: money.New(1000, money.USD)})
	part := h.chargeRef("bank_a", "a2", cardnum.SimulatorPAN("06", 3), "pay_2")
	h.do(http.MethodPost, "/banks/bank_a/v1/refunds", RefundRequest{RefundID: "r2", BankRef: part.BankRef, Amount: money.New(400, money.USD)})
	h.chargeRef("bank_a", "a3", cardnum.SimulatorPAN("06", 4), "pay_3")
	h.do(http.MethodPost, "/banks/bank_a/v1/reversals", map[string]string{"attempt_id": "a3"})
	clk.Add(time.Hour)
	f := h.feed("bank_a", 0)
	if len(f.Notices) != 1 || f.Notices[0].Reference != "pay_2" || f.Notices[0].Amount.Minor != 600 {
		t.Fatalf("notices: %+v", f.Notices)
	}
}

func TestAcceptDeadlineAndWithdrawal(t *testing.T) {
	h, clk := newTimedHarness(t)
	for _, a := range []string{"a1", "a2", "a3", "a4"} {
		h.chargeRef("bank_a", a, "4242424242424242", "ref_"+a)
	}
	open := func(attempt string, body map[string]any) string {
		body["bank"], body["attempt_id"] = "bank_a", attempt
		if _, ok := body["reason"]; !ok {
			body["reason"] = "general"
		}
		rec := h.do(http.MethodPost, "/v1/test/chargebacks", body)
		if rec.Code != http.StatusCreated {
			t.Fatalf("open %s: %d %s", attempt, rec.Code, rec.Body)
		}
		var out struct {
			CaseID string `json:"case_id"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return out.CaseID
	}
	accepted := open("a1", map[string]any{})
	late := open("a2", map[string]any{"respond_within": "1h"})
	withdrawn := open("a3", map[string]any{"amount": money.New(300, money.USD)})
	partial := open("a4", map[string]any{"amount": money.New(300, money.USD), "outcome_if_contested": "lost"})

	if rec := h.do(http.MethodPost, "/v1/test/chargebacks", map[string]any{"bank": "bank_a", "attempt_id": "a4", "reason": "general", "amount": money.New(1001, money.USD)}); rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("amount above the charge: %d", rec.Code)
	}
	if rec := h.do(http.MethodPost, "/v1/test/chargebacks", map[string]any{"bank": "bank_a", "attempt_id": "nope", "reason": "general"}); rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("unknown attempt: %d", rec.Code)
	}

	if code := h.respondTo("bank_a", accepted, ActionAccept); code != http.StatusOK {
		t.Fatalf("accept: %d", code)
	}
	if rec := h.do(http.MethodPost, "/v1/test/chargebacks/"+withdrawn+"/withdraw", nil); rec.Code != http.StatusNoContent {
		t.Fatalf("withdraw: %d", rec.Code)
	}
	if rec := h.do(http.MethodPost, "/v1/test/chargebacks/"+withdrawn+"/withdraw", nil); rec.Code != http.StatusNoContent {
		t.Fatalf("withdraw again: %d", rec.Code)
	}
	if rec := h.do(http.MethodPost, "/v1/test/chargebacks/"+accepted+"/withdraw", nil); rec.Code != http.StatusConflict {
		t.Fatalf("withdraw a resolved case: %d", rec.Code)
	}
	clk.Add(time.Hour)
	if code := h.respondTo("bank_a", late, ActionContest); code != http.StatusConflict {
		t.Fatalf("contest after respond_by: %d", code)
	}

	got := map[string]string{}
	for _, n := range h.feed("bank_a", 0).Notices {
		if n.Type != NoticeOpened {
			got[n.CaseID] = n.Type + "/" + n.Outcome
		}
	}
	want := map[string]string{accepted: "resolved/lost", late: "resolved/lost", withdrawn: "withdrawn/"}
	for id, w := range want {
		if got[id] != w {
			t.Fatalf("case %s: %q, want %q (all %v)", id, got[id], w, got)
		}
	}
	if _, ok := got[partial]; ok {
		t.Fatalf("partial case closed early: %v", got)
	}
}

func TestRefundsLeaveOutWhatChargebacksHold(t *testing.T) {
	h, clk := newTimedHarness(t)
	refund := func(id, bankRef string, minor int64) string {
		rec := h.do(http.MethodPost, "/banks/bank_a/v1/refunds", RefundRequest{RefundID: id, BankRef: bankRef, Amount: money.New(minor, money.USD)})
		var out RefundResponse
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return out.Status + "/" + out.FailureCode
	}
	open := func(attempt string, body map[string]any) (string, int) {
		body["bank"], body["attempt_id"], body["reason"] = "bank_a", attempt, "general"
		rec := h.do(http.MethodPost, "/v1/test/chargebacks", body)
		var out struct {
			CaseID string `json:"case_id"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return out.CaseID, rec.Code
	}

	won := h.chargeRef("bank_a", "a1", "4242424242424242", "pay_won")
	wonCase, _ := open("a1", map[string]any{"amount": money.New(600, money.USD)})
	if got := refund("r1", won.BankRef, 500); got != "failed/charged_back" {
		t.Fatalf("refund over the held 600: %s", got)
	}
	if got := refund("r2", won.BankRef, 400); got != "completed/" {
		t.Fatalf("refund of what is left: %s", got)
	}
	if _, code := open("a1", map[string]any{}); code != http.StatusUnprocessableEntity {
		t.Fatalf("second chargeback with nothing left: %d", code)
	}
	if code := h.respondTo("bank_a", wonCase, ActionContest); code != http.StatusOK {
		t.Fatalf("contest: %d", code)
	}
	clk.Add(3 * 24 * time.Hour)
	h.feed("bank_a", 0) // the bank decides when someone looks
	if got := refund("r3", won.BankRef, 600); got != "completed/" {
		t.Fatalf("refund after the chargeback was won: %s", got)
	}

	lost := h.chargeRef("bank_a", "a2", "4242424242424242", "pay_lost")
	lostCase, _ := open("a2", map[string]any{})
	if code := h.respondTo("bank_a", lostCase, ActionAccept); code != http.StatusOK {
		t.Fatalf("accept: %d", code)
	}
	if got := refund("r4", lost.BankRef, 1); got != "failed/charged_back" {
		t.Fatalf("refund after a lost chargeback: %s", got)
	}

	withdrawn := h.chargeRef("bank_a", "a3", "4242424242424242", "pay_wd")
	wdCase, _ := open("a3", map[string]any{})
	if rec := h.do(http.MethodPost, "/v1/test/chargebacks/"+wdCase+"/withdraw", nil); rec.Code != http.StatusNoContent {
		t.Fatalf("withdraw: %d", rec.Code)
	}
	if got := refund("r5", withdrawn.BankRef, 1000); got != "completed/" {
		t.Fatalf("refund after a withdrawn chargeback: %s", got)
	}
}
