package banksim

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

// The clock starts at 10:00 UTC, the start of period 498 922 with hour-long periods.
func newSettlementHarness(t *testing.T) (harness, *clock, *Server) {
	clk := &clock{now: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)}
	sim := New(Config{
		Banks: []string{"bank_a", "bank_b"}, ChargebackDelay: time.Hour, RespondWithin: 2 * time.Hour, DecisionDelay: time.Hour,
		SettlementPeriod: time.Hour, FileDelay: 10 * time.Minute, AcquirerFees: map[string]int64{"bank_a": 150},
	}, prometheus.NewRegistry())
	sim.now = clk.Now
	mux := http.NewServeMux()
	sim.Routes(mux)
	return harness{t: t, mux: mux}, clk, sim
}

type parsedFile struct {
	header []string
	lines  [][]string
	totals [][]string
}

func (h harness) file(bank string, period int64) (int, parsedFile) {
	h.t.Helper()
	rec := h.do(http.MethodGet, "/banks/"+bank+"/v1/settlement-files/"+strconv.FormatInt(period, 10), nil)
	if rec.Code != http.StatusOK {
		return rec.Code, parsedFile{}
	}
	r := csv.NewReader(bytes.NewReader(rec.Body.Bytes()))
	r.FieldsPerRecord = -1
	records, err := r.ReadAll()
	if err != nil || len(records) < 2 {
		h.t.Fatalf("parse file: %v %q", err, rec.Body)
	}
	f := parsedFile{header: records[0]}
	for _, rec := range records[2:] {
		if rec[0] == LineTotal {
			f.totals = append(f.totals, rec)
		} else {
			f.lines = append(f.lines, rec)
		}
	}
	return http.StatusOK, f
}

func (f parsedFile) refs() []string {
	out := []string{}
	for _, l := range f.lines {
		out = append(out, l[0]+":"+l[2])
	}
	return out
}

func approve(h harness, bank, attempt, ref string, minor int64) ChargeResponse {
	rec := h.do(http.MethodPost, "/banks/"+bank+"/v1/charges", ChargeRequest{
		AttemptID: attempt, Card: Card{PAN: "4242424242424242"}, Amount: money.New(minor, money.USD), Reference: ref,
	})
	var resp ChargeResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp.Status != "approved" {
		h.t.Fatalf("charge %s: %d %s", attempt, rec.Code, rec.Body)
	}
	return resp
}

const p0 = int64(498922)

func TestPeriodAssignmentAtTheBoundaries(t *testing.T) {
	h, clk, sim := newSettlementHarness(t)
	if got := sim.periodOf(clk.Now()); got != p0 {
		t.Fatalf("period of 10:00: %d", got)
	}
	approve(h, "bank_a", "a1", "pay-first", 1000) // 10:00:00, the first instant of p0
	clk.Add(time.Hour - time.Nanosecond)
	approve(h, "bank_a", "a2", "pay-last", 1000) // the last instant of p0
	clk.Add(time.Nanosecond)
	approve(h, "bank_a", "a3", "pay-next", 1000) // 11:00:00 is p0+1

	clk.Add(10*time.Minute - time.Nanosecond)
	if code, _ := h.file("bank_a", p0); code != http.StatusNotFound {
		t.Fatalf("file before FILE_DELAY: %d", code)
	}
	clk.Add(time.Nanosecond)
	code, f := h.file("bank_a", p0)
	if code != http.StatusOK {
		t.Fatalf("file after FILE_DELAY: %d", code)
	}
	if got := f.refs(); len(got) != 2 || got[0] != "capture:pay-first" || got[1] != "capture:pay-last" {
		t.Fatalf("p0 lines: %v", got)
	}
	if f.header[0] != sim.fileID("bank_a", p0) || f.header[1] != "bank_a" || f.header[2] != strconv.FormatInt(p0, 10) ||
		f.header[3] != "2026-12-01T10:00:00Z" || f.header[4] != "2026-12-01T11:00:00Z" {
		t.Fatalf("header: %v", f.header)
	}
}

func TestFeesTotalsAndTheSameFileOnEveryDownload(t *testing.T) {
	h, clk, _ := newSettlementHarness(t)
	approve(h, "bank_a", "a1", "pay-1", 1050) // 1.5% of 1050 = 15.75 → 16
	approve(h, "bank_a", "a2", "pay-2", 1030) // 15.45 → 15
	approve(h, "bank_a", "a3", "pay-3", 1100) // 16.5 → 16 (half to even)
	approve(h, "bank_b", "b1", "pay-b", 1000) // bank_b has no fee configured
	clk.Add(70 * time.Minute)

	_, f := h.file("bank_a", p0)
	fees := map[string]string{}
	for _, l := range f.lines {
		fees[l[2]] = l[5] + "/" + l[6]
	}
	if fees["pay-1"] != "16/1034" || fees["pay-2"] != "15/1015" || fees["pay-3"] != "16/1084" {
		t.Fatalf("fee/net: %v", fees)
	}
	if len(f.totals) != 1 || f.totals[0][3] != "USD" || f.totals[0][4] != "3180" || f.totals[0][5] != "47" || f.totals[0][6] != "3133" {
		t.Fatalf("totals: %v", f.totals)
	}
	_, again := h.file("bank_a", p0)
	if len(again.lines) != 3 || again.header[0] != f.header[0] {
		t.Fatalf("second download differs: %v", again)
	}
	if _, fb := h.file("bank_b", p0); len(fb.lines) != 1 || fb.lines[0][5] != "0" {
		t.Fatalf("bank_b: %v", fb.lines)
	}
}

func TestRefundsAndLostChargebacksLandInTheirOwnPeriod(t *testing.T) {
	h, clk, _ := newSettlementHarness(t)
	refunded := approve(h, "bank_a", "a1", "pay-refunded", 1000)
	approve(h, "bank_a", "a2", "pay-reversed", 1000)
	h.do(http.MethodPost, "/banks/bank_a/v1/reversals", map[string]string{"attempt_id": "a2"})
	h.chargeRef("bank_a", "a3", cardnum.SimulatorPAN("06", 1), "pay-lost")

	clk.Add(30 * time.Minute)
	if rec := h.do(http.MethodPost, "/banks/bank_a/v1/refunds", RefundRequest{RefundID: "rf-1", BankRef: refunded.BankRef, Amount: money.New(300, money.USD)}); rec.Code != http.StatusOK {
		t.Fatalf("refund: %d", rec.Code)
	}
	// The 06 card is disputed an hour after approval (10:00 → 11:00) and lost when nobody answers
	// within two hours (13:00).
	clk.Add(4 * time.Hour)

	_, f := h.file("bank_a", p0)
	want := []string{"capture:pay-refunded", "capture:pay-lost", "refund:rf-1"}
	got := f.refs()
	if len(got) != 3 || got[2] != want[2] || !contains(got, want[0]) || !contains(got, want[1]) {
		t.Fatalf("p0: %v, want %v (reversed charges never appear)", got, want)
	}
	for _, l := range f.lines {
		if l[0] == LineRefund && (l[1] != "pay-refunded" || l[4] != "-300" || l[6] != "-300") {
			t.Fatalf("refund line: %v", l)
		}
	}
	if _, f1 := h.file("bank_a", p0+1); len(f1.lines) != 0 {
		t.Fatalf("p0+1 should be empty: an opened chargeback moves no money: %v", f1.refs())
	}
	_, f3 := h.file("bank_a", p0+3)
	if len(f3.lines) != 1 || f3.lines[0][0] != LineChargeback || f3.lines[0][1] != "pay-lost" || f3.lines[0][4] != "-1000" {
		t.Fatalf("p0+3 (lost at 13:00): %v", f3.lines)
	}
	if f3.lines[0][7] != "2026-12-01T13:00:00Z" {
		t.Fatalf("lost at the deadline, not when the file was read: %v", f3.lines[0])
	}
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func TestFaultsChangeTheLinesAndTheTotalsFollow(t *testing.T) {
	h, clk, _ := newSettlementHarness(t)
	for i, ref := range []string{"pay-drop", "pay-amount", "pay-dup", "pay-clean"} {
		approve(h, "bank_a", "a"+strconv.Itoa(i), ref, 1000)
	}
	// At 10:00 the next file is still p0-1's (ready at 10:10); from 10:10 on it is p0's.
	clk.Add(10 * time.Minute)
	rec := h.do(http.MethodPost, "/v1/test/settlement/faults", map[string]any{"bank": "bank_a", "faults": []map[string]any{
		{"drop": "pay-drop"},
		{"amount": "pay-amount", "delta_minor": -1},
		{"duplicate": "pay-dup"},
		{"unknown": map[string]any{"currency": "USD", "gross_minor": 777}},
	}})
	var planted struct {
		NextPeriod  int64    `json:"next_period"`
		UnknownRefs []string `json:"unknown_refs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &planted); err != nil || planted.NextPeriod != p0 || len(planted.UnknownRefs) != 1 {
		t.Fatalf("plant: %d %s", rec.Code, rec.Body)
	}
	clk.Add(60 * time.Minute)

	_, f := h.file("bank_a", p0)
	got := f.refs()
	want := []string{"capture:pay-amount", "capture:pay-clean", "capture:pay-dup", "capture:pay-dup", "capture:" + planted.UnknownRefs[0]}
	if len(got) != len(want) {
		t.Fatalf("lines: %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("lines: %v, want %v", got, want)
		}
	}
	if f.lines[0][4] != "999" || f.lines[0][6] != "984" {
		t.Fatalf("amount fault: %v", f.lines[0])
	}
	// 999 + 1000·3 + 777 gross; fees 15 + 15·3 + 12 (777 × 1.5% = 11.655 → 12).
	if f.totals[0][4] != "4776" || f.totals[0][5] != "72" || f.totals[0][6] != "4704" {
		t.Fatalf("totals: %v", f.totals)
	}
}

func TestSyntheticFileStreamsTheAskedNumberOfLines(t *testing.T) {
	h, _, _ := newSettlementHarness(t)
	rec := h.do(http.MethodPost, "/v1/test/settlement/synthetic", map[string]any{"bank": "bank_load", "period": 7, "lines": 2500})
	if rec.Code != http.StatusOK {
		t.Fatalf("plant: %d %s", rec.Code, rec.Body)
	}
	code, f := h.file("bank_load", 7)
	if code != http.StatusOK || len(f.lines) != 2500 || len(f.totals) != 1 {
		t.Fatalf("synthetic: %d, %d lines, %d totals", code, len(f.lines), len(f.totals))
	}
	var gross, fee, net int64
	seen := map[string]bool{}
	for _, l := range f.lines {
		g, _ := strconv.ParseInt(l[4], 10, 64)
		fe, _ := strconv.ParseInt(l[5], 10, 64)
		n, _ := strconv.ParseInt(l[6], 10, 64)
		gross, fee, net = gross+g, fee+fe, net+n
		seen[l[2]] = true
	}
	if len(seen) != 2500 || f.totals[0][4] != strconv.FormatInt(gross, 10) || f.totals[0][5] != strconv.FormatInt(fee, 10) || f.totals[0][6] != strconv.FormatInt(net, 10) {
		t.Fatalf("unique refs %d, totals %v vs %d/%d/%d", len(seen), f.totals, gross, fee, net)
	}
}

func TestPayoutRailIsIdempotentAndFailsWhenScripted(t *testing.T) {
	h, _, _ := newSettlementHarness(t)
	pay := func(id, merchant string) PayoutResponse {
		rec := h.do(http.MethodPost, "/v1/payouts", PayoutRequest{PayoutID: id, MerchantID: merchant, Amount: money.New(500, money.USD)})
		var out PayoutResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("payout: %d %s", rec.Code, rec.Body)
		}
		return out
	}
	first := pay("po-1", "m1")
	if first.Status != PayoutPaid || first.RailRef == "" || pay("po-1", "m1") != first {
		t.Fatalf("paid payout not idempotent: %+v", first)
	}
	h.do(http.MethodPut, "/v1/test/payouts/merchants/m2", map[string]bool{"fail": true})
	if got := pay("po-2", "m2"); got.Status != PayoutFailed || got.Code != "account_closed" {
		t.Fatalf("scripted failure: %+v", got)
	}
	h.do(http.MethodPut, "/v1/test/payouts/merchants/m2", map[string]bool{"fail": false})
	if got := pay("po-2", "m2"); got.Status != PayoutFailed {
		t.Fatalf("a repeat keeps the first answer: %+v", got)
	}
	if got := pay("po-3", "m2"); got.Status != PayoutPaid {
		t.Fatalf("after reset: %+v", got)
	}
	if rec := h.do(http.MethodPost, "/v1/payouts", PayoutRequest{PayoutID: "po-4", MerchantID: "m1"}); rec.Code != http.StatusBadRequest {
		t.Fatalf("zero amount: %d", rec.Code)
	}
}
