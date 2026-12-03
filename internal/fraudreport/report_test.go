package fraudreport

import (
	"math"
	"testing"
)

func TestCompute(t *testing.T) {
	labels := []Label{{"f1", "card_testing", "fraud"}, {"f2", "card_testing", "fraud"}, {"l1", "legit", "legit"}, {"l2", "legit", "legit"}, {"l3", "legit", "legit"}, {"l4", "legit", "legit"}}
	v := func(mode string) Hit { return Hit{RuleID: "dev", Version: 1, Mode: mode} }
	decisions := []Decision{
		{PaymentID: "f1", Decision: "decline", ShadowDecision: "decline", Hits: []Hit{v("active")}},
		{PaymentID: "f2", Decision: "approve", ShadowDecision: "decline", Hits: []Hit{{RuleID: "dev", Version: 2, Mode: "shadow"}}},
		{PaymentID: "l1", Decision: "decline", ShadowDecision: "decline", Hits: []Hit{v("active")}},
		{PaymentID: "l2", Decision: "approve", ShadowDecision: "approve"},
		{PaymentID: "l3", Decision: "approve", ShadowDecision: "approve"},
		{PaymentID: "l4", Decision: "challenge", ShadowDecision: "challenge"},
		{PaymentID: "unlabelled", Decision: "decline", Hits: []Hit{v("active")}},
	}
	rows, totals := Compute(decisions, labels)
	if totals != (Totals{Labelled: 6, Fraud: 2, Legit: 4}) {
		t.Fatalf("totals %+v", totals)
	}
	got := map[string]Row{}
	for _, r := range rows {
		got[r.Name+"/"+r.Mode] = r
	}
	near := func(a, b float64) bool { return math.Abs(a-b) < 1e-9 }
	if r := got["dev v1/active"]; r.Fired != 2 || !near(r.Precision, 0.5) || !near(r.Recall, 0.5) || !near(r.FPRate, 0.25) {
		t.Fatalf("dev v1: %+v", r)
	}
	if r := got["dev v2/shadow"]; r.Fired != 1 || !near(r.Precision, 1) || !near(r.Recall, 0.5) || r.FPRate != 0 {
		t.Fatalf("dev v2: %+v", r)
	}
	if r := got["decision: decline/shadow"]; r.Fired != 3 || !near(r.Recall, 1) || !near(r.FPRate, 0.25) {
		t.Fatalf("shadow decision: %+v", r)
	}
	if r := got["decision: challenge/active"]; r.Fired != 1 || r.FraudHits != 0 {
		t.Fatalf("challenges: %+v", r)
	}
}
