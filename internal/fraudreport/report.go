// Package fraudreport joins antifraud's rule hits with trafficgen's labels: precision, recall
// and false-positive rate per rule version, active and shadow. It runs outside antifraud, so the
// system under test never sees the answer key.
package fraudreport

import (
	"cmp"
	"fmt"
	"io"
	"slices"
)

type Hit struct {
	RuleID  string `json:"rule_id"`
	Version int    `json:"version"`
	Mode    string `json:"mode"`
}

type Decision struct {
	PaymentID      string `json:"payment_id"`
	Decision       string `json:"decision"`
	ShadowDecision string `json:"shadow_decision"`
	Score          int    `json:"score"`
	Hits           []Hit  `json:"hits"`
}

type Label struct {
	PaymentID string `json:"payment_id"`
	Scenario  string `json:"scenario"`
	Label     string `json:"label"`
}

const fraud = "fraud"

// Row is one rule version, or the decision as a whole ("decision", mode active or shadow).
type Row struct {
	Name      string
	Mode      string
	Fired     int
	FraudHits int
	Precision float64
	Recall    float64
	FPRate    float64
}

type Totals struct {
	Labelled, Fraud, Legit int
}

// Compute counts only payments trafficgen labelled and antifraud checked; everything else
// (smoke, the console, renewals) has no ground truth.
func Compute(decisions []Decision, labels []Label) ([]Row, Totals) {
	byPayment := map[string]string{}
	for _, l := range labels {
		byPayment[l.PaymentID] = l.Label
	}
	type key struct{ name, mode string }
	fired, fraudHits := map[key]int{}, map[key]int{}
	var t Totals
	for _, d := range decisions {
		label, ok := byPayment[d.PaymentID]
		if !ok {
			continue
		}
		t.Labelled++
		isFraud := label == fraud
		if isFraud {
			t.Fraud++
		} else {
			t.Legit++
		}
		count := func(k key) {
			fired[k]++
			if isFraud {
				fraudHits[k]++
			}
		}
		for _, h := range d.Hits {
			count(key{fmt.Sprintf("%s v%d", h.RuleID, h.Version), h.Mode})
		}
		if d.Decision == "decline" {
			count(key{"decision: decline", "active"})
		}
		if d.ShadowDecision == "decline" {
			count(key{"decision: decline", "shadow"})
		}
		if d.Decision == "challenge" {
			count(key{"decision: challenge", "active"})
		}
	}
	rows := make([]Row, 0, len(fired))
	for k, n := range fired {
		r := Row{Name: k.name, Mode: k.mode, Fired: n, FraudHits: fraudHits[k]}
		r.Precision = ratio(r.FraudHits, n)
		r.Recall = ratio(r.FraudHits, t.Fraud)
		r.FPRate = ratio(n-r.FraudHits, t.Legit)
		rows = append(rows, r)
	}
	slices.SortFunc(rows, func(a, b Row) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Mode, b.Mode))
	})
	return rows, t
}

func ratio(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

func Write(w io.Writer, rows []Row, t Totals) error {
	if _, err := fmt.Fprintf(w, "Labelled payments checked: %d (fraud %d, legit %d)\n\n", t.Labelled, t.Fraud, t.Legit); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "| Rule version | Mode | Fired | On fraud | Precision | Recall | FP rate |\n|---|---|---|---|---|---|---|"); err != nil {
		return err
	}
	for _, r := range rows {
		if _, err := fmt.Fprintf(w, "| %s | %s | %d | %d | %.1f %% | %.1f %% | %.2f %% |\n",
			r.Name, r.Mode, r.Fired, r.FraudHits, 100*r.Precision, 100*r.Recall, 100*r.FPRate); err != nil {
			return err
		}
	}
	return nil
}
