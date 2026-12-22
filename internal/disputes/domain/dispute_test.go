package domain

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"pgregory.net/rapid"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func opened(reason string) Dispute {
	return Open(uuid.New(), Opened{
		Bank: "bank_a", CaseID: "cb_1", PaymentID: uuid.New(), Amount: money.New(1000, money.USD),
		Reason: reason, RespondBy: t0.Add(time.Hour),
	}, money.New(1500, money.USD), t0)
}

// saga runs a dispute the way the service does: one step in flight at most, inputs applied in
// between, and a fake ledger and bank that record what the steps did.
type saga struct {
	d        Dispute
	inFlight Step
	matched  bool

	freezes, releases, debits int
	submits                   []string
	events                    []string
	order                     []string // ledger calls in order
}

func (s *saga) apply(d Dispute, events []Event) {
	s.d = d
	for _, e := range events {
		s.events = append(s.events, e.Type)
	}
	if s.inFlight == "" {
		s.inFlight = Next(s.d)
	}
}

func (s *saga) runStep(t *rapid.T) {
	step := s.inFlight
	if step == "" {
		return
	}
	s.inFlight = ""
	switch step {
	case StepCollect:
		if s.matched {
			s.apply(Collected(s.d, Payment{MerchantID: "m"}, nil))
		} else {
			s.apply(Unmatched(s.d))
		}
		return
	case StepFreeze:
		s.freezes++
	case StepSubmit:
		s.submits = append(s.submits, s.d.Response.Action)
	case StepRelease:
		s.releases++
	case StepDebit:
		s.debits++
	}
	if step != StepSubmit {
		s.order = append(s.order, string(step))
	}
	d, events, err := StepDone(s.d, step)
	if err != nil {
		t.Fatal(err)
	}
	s.apply(d, events)
}

func TestSagaInvariantsUnderAnyInputOrder(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := &saga{d: opened(rapid.SampledFrom([]string{"fraudulent", "general"}).Draw(t, "reason")), matched: rapid.Float64().Draw(t, "m") < 0.9}
		s.inFlight = Next(s.d)
		inputs := rapid.SliceOfN(rapid.SampledFrom([]string{
			"step", "step", "step", "won", "lost", "withdrawn", "contest", "accept", "deadline",
		}), 0, 30).Draw(t, "inputs")
		for _, in := range inputs {
			switch in {
			case "step":
				s.runStep(t)
			case "won", "lost":
				s.apply(Resolved(s.d, in == "won"))
			case "withdrawn":
				s.apply(Withdrawn(s.d))
			case "contest", "accept":
				d, events, err := Respond(s.d, in, &Evidence{Text: "receipt"}, t0)
				if err != nil && !errors.Is(err, ErrNotOpen) {
					t.Fatal(err)
				}
				s.apply(d, events)
			case "deadline":
				s.apply(Deadline(s.d, t0))
			}
		}
		// Let the saga finish: drain steps, and if it still waits for the merchant, let the
		// deadline pass, and if it waits for the bank, let the bank decide.
		for range 20 {
			s.runStep(t)
		}
		s.apply(Deadline(s.d, t0))
		for range 20 {
			s.runStep(t)
		}
		s.apply(Resolved(s.d, rapid.Bool().Draw(t, "final")))
		for range 20 {
			s.runStep(t)
		}
		check(t, s)
	})
}

func check(t *rapid.T, s *saga) {
	d := s.d
	if s.inFlight != "" || Next(d) != "" {
		t.Fatalf("saga did not finish: in flight %q, next %q, status %s", s.inFlight, Next(d), d.Status)
	}
	if !d.Status.Closed() {
		t.Fatalf("status %s after the bank decided", d.Status)
	}
	if !s.matched {
		if d.Status != StatusUnmatched || s.freezes+s.releases+s.debits != 0 || len(s.events) != 0 {
			t.Fatalf("unmatched dispute touched money or merchants: %+v", s)
		}
		return
	}
	if s.freezes != 1 || s.releases+s.debits != 1 || s.order[0] != string(StepFreeze) {
		t.Fatalf("ledger calls %v: want one freeze, then one settlement", s.order)
	}
	switch d.Status {
	case StatusWon, StatusWithdrawn:
		if s.releases != 1 || d.Funds != FundsReleased {
			t.Fatalf("%s but funds %s (releases %d, debits %d)", d.Status, d.Funds, s.releases, s.debits)
		}
	case StatusLost:
		if s.debits != 1 || d.Funds != FundsDebited {
			t.Fatalf("lost but funds %s (releases %d, debits %d)", d.Funds, s.releases, s.debits)
		}
	default:
		t.Fatalf("matched dispute ended %s", d.Status)
	}
	if len(s.submits) > 1 {
		t.Fatalf("submitted %v", s.submits)
	}
	if len(s.submits) == 1 && (d.Response == nil || s.submits[0] != d.Response.Action) {
		t.Fatalf("submitted %v, response %+v", s.submits, d.Response)
	}
	if d.Response != nil && d.Response.Action == ActionAccept && d.Status != StatusLost {
		t.Fatalf("accepted but %s", d.Status)
	}
	want := map[Status]string{StatusWon: contracts.TypeDisputeWon, StatusWithdrawn: contracts.TypeDisputeWon, StatusLost: contracts.TypeDisputeLost}[d.Status]
	if len(s.events) != 2 || s.events[0] != contracts.TypeDisputeOpened || s.events[1] != want {
		t.Fatalf("events %v, want opened then %s", s.events, want)
	}
}

func TestRespondRules(t *testing.T) {
	d := opened("general")
	d, _ = Collected(d, Payment{MerchantID: "m"}, nil)
	if _, _, err := Respond(d, ActionContest, &Evidence{Text: "x"}, t0); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("respond before the freeze: %v", err)
	}
	d, _ = Frozen(d)
	if _, _, err := Respond(d, ActionContest, nil, t0); !errors.Is(err, ErrEvidenceRequired) {
		t.Fatalf("contest without evidence: %v", err)
	}
	if _, _, err := Respond(d, "maybe", nil, t0); !errors.Is(err, ErrUnknownAction) {
		t.Fatalf("unknown action: %v", err)
	}
	d, events, err := Respond(d, ActionContest, &Evidence{Text: "tracking number"}, t0)
	if err != nil || len(events) != 0 || d.Status != StatusSubmitting || Next(d) != StepSubmit {
		t.Fatalf("contest: %v %v %s %s", err, events, d.Status, Next(d))
	}
	again, events, err := Respond(d, ActionContest, &Evidence{Text: "other"}, t0)
	if err != nil || len(events) != 0 || again.Response.Evidence.Text != "tracking number" {
		t.Fatalf("repeat contest: %v %v %+v", err, events, again.Response)
	}
	if _, _, err := Respond(d, ActionAccept, nil, t0); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("accept after contest: %v", err)
	}
	if late, events := Deadline(d, t0); late.Status != StatusSubmitting || len(events) != 0 {
		t.Fatalf("deadline after contest: %s %v", late.Status, events)
	}
}

func TestLostEventCarriesFeeFraudAndSubscription(t *testing.T) {
	sub := uuid.New()
	d := opened("fraudulent")
	d, _ = Collected(d, Payment{MerchantID: "m", SubscriptionID: &sub}, nil)
	d, _ = Frozen(d)
	d, events := Deadline(d, t0)
	if len(events) != 1 {
		t.Fatalf("events %v", events)
	}
	lost, ok := events[0].Data.(contracts.DisputeLost)
	if !ok || !lost.Fraud || lost.Fee.Minor != 1500 || lost.SubscriptionID == nil || *lost.SubscriptionID != sub || lost.Resolution != contracts.ResolutionDeadline {
		t.Fatalf("lost event %+v", events[0].Data)
	}
	if d.Response.By != "deadline" || Next(d) != StepSubmit {
		t.Fatalf("after the deadline: %+v next %s", d.Response, Next(d))
	}
}
