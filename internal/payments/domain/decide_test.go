package domain

import (
	"errors"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"pgregory.net/rapid"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

var pricing = Pricing{BPS: 290, FixedMinor: 30}

func mustDecide(t *testing.T, p Payment, cmd Command) Payment {
	t.Helper()
	events, err := Decide(p, cmd)
	if err != nil {
		t.Fatalf("%s: %v", cmd.commandName(), err)
	}
	for _, e := range events {
		p = Apply(p, e)
	}
	return p
}

func newPayment(t *testing.T, minor int64) Payment {
	t.Helper()
	return mustDecide(t, Payment{}, Create{
		PaymentID: uuid.New(), AttemptID: uuid.New(), MerchantID: "m_1",
		Amount: money.New(minor, money.USD), CardToken: "tok_ok", Bank: "bank_a",
	})
}

func captured(t *testing.T, minor int64) Payment {
	t.Helper()
	return mustDecide(t, newPayment(t, minor), RecordApproval{BankRef: "ref_1", Pricing: pricing})
}

func amount(minor int64) *money.Amount {
	a := money.New(minor, money.USD)
	return &a
}

func TestCaptureFlow(t *testing.T) {
	p := newPayment(t, 1099)
	if p.Status != StatusProcessing || p.Attempt.Status != AttemptStatusStarted || p.Version != 2 {
		t.Fatalf("after create: %+v", p)
	}
	p = mustDecide(t, p, RecordApproval{BankRef: "ref_1", Pricing: pricing})
	if p.Status != StatusCaptured || p.Fee != money.New(62, money.USD) || p.Attempt.BankRef != "ref_1" {
		t.Fatalf("after approval: %+v", p)
	}
	if _, err := Decide(p, RecordApproval{BankRef: "again", Pricing: pricing}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("second approval: %v", err)
	}
}

func TestDeclineFlow(t *testing.T) {
	p := mustDecide(t, newPayment(t, 1000), RecordDecline{Code: "stolen_card"})
	if p.Status != StatusDeclined || p.Attempt.Decline == nil || p.Attempt.Decline.Category != DeclineHard {
		t.Fatalf("after decline: %+v", p)
	}
	if _, err := Decide(p, StartRefund{RefundID: uuid.New()}); !errors.Is(err, ErrNotRefundable) {
		t.Fatalf("refund of declined: %v", err)
	}
}

func TestTimeoutKeepsProcessing(t *testing.T) {
	p := mustDecide(t, newPayment(t, 1000), RecordTimeout{})
	if p.Status != StatusProcessing || p.Attempt.Status != AttemptStatusTimedOut {
		t.Fatalf("after timeout: %+v", p)
	}
	if _, err := Decide(p, RecordApproval{Pricing: pricing}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("approval after timeout is stage 3's inquiry: %v", err)
	}
}

func TestRefunds(t *testing.T) {
	p := captured(t, 1000)
	first := uuid.New()
	p = mustDecide(t, p, StartRefund{RefundID: first, Amount: amount(400)})

	if _, err := Decide(p, StartRefund{RefundID: uuid.New(), Amount: amount(100)}); !errors.Is(err, ErrRefundInProgress) {
		t.Fatalf("second refund while pending: %v", err)
	}
	p = mustDecide(t, p, RecordRefundResult{RefundID: first, Completed: true, BankRef: "rf_1"})
	if p.Status != StatusPartiallyRefunded || p.Refunded != money.New(400, money.USD) {
		t.Fatalf("after partial: %+v", p)
	}

	if _, err := Decide(p, StartRefund{RefundID: uuid.New(), Amount: amount(601)}); !errors.Is(err, ErrRefundExceedsCaptured) {
		t.Fatalf("over refund: %v", err)
	}
	eur := money.New(100, money.EUR)
	if _, err := Decide(p, StartRefund{RefundID: uuid.New(), Amount: &eur}); !errors.Is(err, money.ErrCurrencyMismatch) {
		t.Fatalf("currency mismatch: %v", err)
	}
	if _, err := Decide(p, StartRefund{RefundID: uuid.New(), Amount: amount(0)}); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("zero refund: %v", err)
	}

	failed := uuid.New()
	p = mustDecide(t, p, StartRefund{RefundID: failed})
	p = mustDecide(t, p, RecordRefundResult{RefundID: failed, FailureCode: "bank_rejected"})
	if p.Refunded != money.New(400, money.USD) || p.Status != StatusPartiallyRefunded {
		t.Fatalf("failed refund changed totals: %+v", p)
	}

	rest := uuid.New()
	p = mustDecide(t, p, StartRefund{RefundID: rest})
	if r, _ := p.Refund(rest); r.Amount != money.New(600, money.USD) {
		t.Fatalf("default amount: %+v", r)
	}
	p = mustDecide(t, p, RecordRefundResult{RefundID: rest, Completed: true})
	if p.Status != StatusRefunded {
		t.Fatalf("after full: %+v", p)
	}
	if _, err := Decide(p, StartRefund{RefundID: uuid.New()}); !errors.Is(err, ErrNotRefundable) {
		t.Fatalf("refund of refunded: %v", err)
	}
}

func TestDecideRequiresExistingPayment(t *testing.T) {
	if _, err := Decide(Payment{}, RecordTimeout{}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("got %v", err)
	}
}

func TestApplyDoesNotShareRefundsWithOlderVersions(t *testing.T) {
	p := captured(t, 1000)
	id := uuid.New()
	before := mustDecide(t, p, StartRefund{RefundID: id, Amount: amount(100)})
	after := mustDecide(t, before, RecordRefundResult{RefundID: id, Completed: true})
	if r, _ := before.Refund(id); r.Status != RefundStatusPending {
		t.Fatalf("older value mutated: %+v", r)
	}
	if r, _ := after.Refund(id); r.Status != RefundStatusCompleted {
		t.Fatalf("new value: %+v", r)
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	events := []Event{
		PaymentCreated{PaymentID: uuid.New(), MerchantID: "m", Amount: money.New(1, money.USD), CardToken: "tok_ok"},
		AttemptStarted{AttemptID: uuid.New(), Bank: "bank_a"},
		AttemptDeclined{AttemptID: uuid.New(), Decline: Decline{Category: DeclineSoft, Code: "do_not_honor", Bank: "bank_a"}},
		RefundCompleted{RefundID: uuid.New(), Amount: money.New(5, money.JPY), BankRef: "x"},
	}
	for _, e := range events {
		typ, payload, err := Encode(e)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(typ, payload)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, e) {
			t.Fatalf("round trip %s: got %#v, want %#v", typ, got, e)
		}
	}
	if _, err := Decode("Nope", []byte(`{}`)); err == nil {
		t.Fatal("unknown type must fail")
	}
}

// Random command sequences: whatever Decide accepts, the refund invariants hold, replaying the
// events rebuilds the same state, and Decide is deterministic.
func TestInvariantsProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		total := rapid.Int64Range(1, 100_000).Draw(t, "amount")
		p := Payment{}
		var history []Event
		apply := func(cmd Command) {
			events, err := Decide(p, cmd)
			again, againErr := Decide(p, cmd)
			if !reflect.DeepEqual(events, again) || (err == nil) != (againErr == nil) {
				t.Fatalf("Decide not deterministic for %T", cmd)
			}
			if err != nil {
				return
			}
			for _, e := range events {
				p = Apply(p, e)
				history = append(history, e)
			}
		}
		apply(Create{PaymentID: uuid.New(), AttemptID: uuid.New(), MerchantID: "m",
			Amount: money.New(total, money.USD), CardToken: "tok", Bank: "bank_a"})

		steps := rapid.IntRange(0, 30).Draw(t, "steps")
		for range steps {
			switch rapid.IntRange(0, 5).Draw(t, "cmd") {
			case 0:
				apply(RecordApproval{BankRef: "r", Pricing: pricing})
			case 1:
				apply(RecordDecline{Code: rapid.SampledFrom([]string{"do_not_honor", "stolen_card"}).Draw(t, "code")})
			case 2:
				apply(RecordTimeout{})
			case 3:
				var amt *money.Amount
				if rapid.Bool().Draw(t, "explicit") {
					amt = amount(rapid.Int64Range(-5, total+5).Draw(t, "refund"))
				}
				apply(StartRefund{RefundID: uuid.New(), Amount: amt})
			case 4, 5:
				if r, ok := p.PendingRefund(); ok {
					apply(RecordRefundResult{RefundID: r.ID, Completed: rapid.Bool().Draw(t, "completed")})
				}
			}

			if p.Refunded.Minor < 0 || p.Refunded.Minor > p.Amount.Minor {
				t.Fatalf("refunded %d outside [0, %d]", p.Refunded.Minor, p.Amount.Minor)
			}
			pending := 0
			var completed int64
			for _, r := range p.Refunds {
				if r.Status == RefundStatusPending {
					pending++
				}
				if r.Status == RefundStatusCompleted {
					completed += r.Amount.Minor
				}
			}
			if pending > 1 {
				t.Fatalf("%d pending refunds", pending)
			}
			if completed != p.Refunded.Minor {
				t.Fatalf("completed refunds %d != refunded %d", completed, p.Refunded.Minor)
			}
			wantStatus := p.Status
			switch {
			case p.Refunded.Minor == p.Amount.Minor:
				wantStatus = StatusRefunded
			case p.Refunded.Minor > 0:
				wantStatus = StatusPartiallyRefunded
			}
			if p.Status != wantStatus {
				t.Fatalf("status %s with refunded %d of %d", p.Status, p.Refunded.Minor, p.Amount.Minor)
			}
			if !reflect.DeepEqual(Rebuild(history), p) {
				t.Fatal("replaying history does not rebuild the state")
			}
		}
	})
}
