package domain

import (
	"errors"
	"reflect"
	"testing"
	"time"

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
		Amount: money.New(minor, money.USD), CardToken: "tok_ok", Bank: "bank_a", Risk: Risk{Decision: RiskApprove},
	})
}

func captured(t *testing.T, minor int64) Payment {
	t.Helper()
	p := newPayment(t, minor)
	return mustDecide(t, p, RecordApproval{AttemptID: p.Attempt().ID, BankRef: "ref_1", Pricing: pricing})
}

func amount(minor int64) *money.Amount {
	a := money.New(minor, money.USD)
	return &a
}

func next(bank string) *NextAttempt { return &NextAttempt{AttemptID: uuid.New(), Bank: bank} }

func TestCaptureFlow(t *testing.T) {
	p := newPayment(t, 1099)
	if p.Status != StatusProcessing || p.Attempt().Status != AttemptStatusStarted || p.Version != 3 || p.Risk.Decision != RiskApprove {
		t.Fatalf("after create: %+v", p)
	}
	id := p.Attempt().ID
	p = mustDecide(t, p, RecordApproval{AttemptID: id, BankRef: "ref_1", Pricing: pricing})
	if p.Status != StatusCaptured || p.Fee != money.New(62, money.USD) || p.Attempt().BankRef != "ref_1" {
		t.Fatalf("after approval: %+v", p)
	}
	if _, err := Decide(p, RecordApproval{AttemptID: id, BankRef: "again", Pricing: pricing}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("second approval: %v", err)
	}
}

func TestDeclineFlow(t *testing.T) {
	p := newPayment(t, 1000)
	p = mustDecide(t, p, RecordDecline{AttemptID: p.Attempt().ID, Code: "stolen_card", Next: next("bank_b")})
	if p.Status != StatusDeclined || p.Decline == nil || p.Decline.Category != DeclineHard || len(p.Attempts) != 1 {
		t.Fatalf("hard decline must not fail over: %+v", p)
	}
	if _, err := Decide(p, StartRefund{RefundID: uuid.New()}); !errors.Is(err, ErrNotRefundable) {
		t.Fatalf("refund of declined: %v", err)
	}
}

func TestFailover(t *testing.T) {
	cases := []struct {
		code     string
		failover bool
	}{
		{"do_not_honor", true},
		{"processing_error", true},
		{CodeBankUnreachable, true},
		{"insufficient_funds", false},
		{"stolen_card", false},
		{"unknown_code", false},
	}
	for _, c := range cases {
		t.Run(c.code, func(t *testing.T) {
			p := newPayment(t, 1000)
			p = mustDecide(t, p, RecordDecline{AttemptID: p.Attempt().ID, Code: c.code, Next: next("bank_b")})
			if failedOver := len(p.Attempts) == 2; failedOver != c.failover {
				t.Fatalf("failover %v, want %v: %+v", failedOver, c.failover, p)
			}
			if c.failover && (p.Status != StatusProcessing || p.Attempt().Bank != "bank_b" || p.Attempts[0].Decline.Code != c.code) {
				t.Fatalf("after failover: %+v", p)
			}
		})
	}
}

func TestFailoverEndsWithoutNextOrOnATriedBank(t *testing.T) {
	p := newPayment(t, 1000)
	if _, err := Decide(p, RecordDecline{AttemptID: p.Attempt().ID, Code: "do_not_honor", Next: next("bank_a")}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("same bank twice: %v", err)
	}
	p = mustDecide(t, p, RecordDecline{AttemptID: p.Attempt().ID, Code: "do_not_honor", Next: next("bank_b")})
	p = mustDecide(t, p, RecordDecline{AttemptID: p.Attempt().ID, Code: "do_not_honor"})
	if p.Status != StatusDeclined || p.Decline.Bank != "bank_b" || len(p.Attempts) != 2 {
		t.Fatalf("out of banks: %+v", p)
	}
}

func TestCommandForAnOlderAttemptIsRefused(t *testing.T) {
	p := newPayment(t, 1000)
	first := p.Attempt().ID
	p = mustDecide(t, p, RecordDecline{AttemptID: first, Code: "do_not_honor", Next: next("bank_b")})
	if _, err := Decide(p, RecordApproval{AttemptID: first, Pricing: pricing}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("approval of the declined attempt: %v", err)
	}
}

func TestTimeoutThenInquiry(t *testing.T) {
	p := newPayment(t, 1000)
	id := p.Attempt().ID
	p = mustDecide(t, p, RecordTimeout{AttemptID: id})
	if p.Status != StatusProcessing || p.Attempt().Status != AttemptStatusTimedOut {
		t.Fatalf("after timeout: %+v", p)
	}
	p = mustDecide(t, p, RecordInquiry{AttemptID: id, Result: "pending"})
	if p.Attempt().Inquiries != 1 {
		t.Fatalf("inquiries: %+v", p.Attempt())
	}

	approved := mustDecide(t, p, RecordApproval{AttemptID: id, BankRef: "late", Pricing: pricing})
	if approved.Status != StatusCaptured {
		t.Fatalf("late approval: %+v", approved)
	}
	declined := mustDecide(t, p, RecordDecline{AttemptID: id, Code: "do_not_honor", Next: next("bank_b")})
	if declined.Status != StatusDeclined || len(declined.Attempts) != 1 {
		t.Fatalf("a decline learned by inquiry never fails over: %+v", declined)
	}
	if _, err := Decide(approved, RecordInquiry{AttemptID: id, Result: "pending"}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("inquiry after capture: %v", err)
	}
}

func TestReversal(t *testing.T) {
	p := newPayment(t, 1000)
	id := p.Attempt().ID
	p = mustDecide(t, p, RecordTimeout{AttemptID: id})
	p = mustDecide(t, p, RecordInquiry{AttemptID: id, Result: "not_found", Reverse: true})
	if p.Attempt().Status != AttemptStatusReversing || p.Status != StatusProcessing {
		t.Fatalf("after the last inquiry: %+v", p)
	}
	if _, err := Decide(p, RecordApproval{AttemptID: id, Pricing: pricing}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("approval while reversing: %v", err)
	}
	if _, err := Decide(p, RecordDecline{AttemptID: id, Code: "reversed"}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("decline while reversing: %v", err)
	}
	p = mustDecide(t, p, RecordReversal{AttemptID: id})
	if p.Status != StatusDeclined || p.Attempt().Status != AttemptStatusReversed ||
		p.Decline == nil || p.Decline.Code != CodeBankTimeout || p.Decline.Category != DeclineSoft {
		t.Fatalf("after reversal: %+v", p)
	}
}

func TestNoFailoverAfterAnInquiryOfACrashedAttempt(t *testing.T) {
	p := newPayment(t, 1000)
	id := p.Attempt().ID
	p = mustDecide(t, p, RecordInquiry{AttemptID: id, Result: "not_found"})
	p = mustDecide(t, p, RecordDecline{AttemptID: id, Code: "do_not_honor", Next: next("bank_b")})
	if p.Status != StatusDeclined || len(p.Attempts) != 1 {
		t.Fatalf("a decline after an inquiry must be final: %+v", p)
	}
}

func TestCrashedAttemptCanBeInquiredWithoutATimeout(t *testing.T) {
	p := newPayment(t, 1000)
	p = mustDecide(t, p, RecordInquiry{AttemptID: p.Attempt().ID, Result: "not_found", Reverse: true})
	if p.Attempt().Status != AttemptStatusReversing {
		t.Fatalf("started attempt: %+v", p)
	}
}

func TestRiskDecisionsAtCreate(t *testing.T) {
	create := func(risk Risk) Payment {
		return mustDecide(t, Payment{}, Create{
			PaymentID: uuid.New(), AttemptID: uuid.New(), MerchantID: "m_1", Amount: money.New(100, money.USD),
			CardToken: "tok_ok", Bank: "bank_a", Customer: Customer{DeviceID: "dev_1"}, Risk: risk,
		})
	}
	fraud := create(Risk{Decision: RiskDecline, Hits: []RuleHit{{Rule: "device_card_velocity", Version: 1}}})
	if fraud.Status != StatusDeclined || len(fraud.Attempts) != 0 || fraud.Decline.Code != CodeFraudSuspected ||
		fraud.Decline.Category != DeclineHard || fraud.Decline.Bank != "" || fraud.Customer.DeviceID != "dev_1" {
		t.Fatalf("fraud decline: %+v", fraud)
	}
	closed := create(Risk{Decision: RiskDecline, Unavailable: true})
	if closed.Decline.Code != CodeRiskUnavailable || closed.Decline.Category != DeclineSoft {
		t.Fatalf("fail-closed: %+v", closed.Decline)
	}
	open := create(Risk{Decision: RiskApprove, Unavailable: true})
	if open.Status != StatusProcessing || open.Attempt().Bank != "bank_a" || !open.Risk.Unavailable {
		t.Fatalf("fail-open: %+v", open)
	}
	if _, err := Decide(Payment{}, Create{PaymentID: uuid.New(), Amount: money.New(1, money.USD)}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("create without a risk decision: %v", err)
	}
	noBank := mustDecide(t, Payment{}, Create{
		PaymentID: uuid.New(), AttemptID: uuid.New(), MerchantID: "m_1", Amount: money.New(100, money.USD),
		CardToken: "tok_ok", Risk: Risk{Decision: RiskApprove},
	})
	if noBank.Status != StatusDeclined || len(noBank.Attempts) != 0 || noBank.Decline.Code != CodeProcessingError ||
		noBank.Decline.Category != DeclineSoft || noBank.Decline.Bank != "" {
		t.Fatalf("every bank skipped: %+v", noBank)
	}
}

func TestCardDeclinesAtCreate(t *testing.T) {
	for code, category := range map[string]DeclineCategory{CodeCardNotFound: DeclineHard, CodeVaultUnavailable: DeclineSoft} {
		events, err := Decide(Payment{}, Create{
			PaymentID: uuid.New(), AttemptID: uuid.New(), MerchantID: "m_1", Amount: money.New(100, money.USD),
			CardToken: "card_unknown", Bank: "bank_a", CardDecline: code,
		})
		if err != nil {
			t.Fatal(err)
		}
		p := Rebuild(events)
		if len(events) != 2 || p.Status != StatusDeclined || len(p.Attempts) != 0 || p.Risk != nil ||
			p.Decline.Code != code || p.Decline.Category != category || p.Decline.Bank != "" {
			t.Fatalf("%s: %+v", code, p)
		}
	}
}

func TestCardSummaryIsKept(t *testing.T) {
	p := mustDecide(t, Payment{}, Create{
		PaymentID: uuid.New(), AttemptID: uuid.New(), MerchantID: "m_1", Amount: money.New(100, money.USD),
		CardToken: "card_a", Card: CardSummary{Last4: "4242", Brand: "visa"}, Bank: "bank_a", Risk: Risk{Decision: RiskApprove},
	})
	if p.Card != (CardSummary{Last4: "4242", Brand: "visa"}) {
		t.Fatalf("card = %+v", p.Card)
	}
}

func TestStreamWithoutRiskRebuilds(t *testing.T) {
	id := uuid.New()
	p := Rebuild([]Event{
		PaymentCreated{PaymentID: id, MerchantID: "m", Amount: money.New(100, money.USD), CardToken: "tok_ok"},
		AttemptStarted{AttemptID: uuid.New(), Bank: "bank_a"},
	})
	if p.Risk != nil || p.Status != StatusProcessing || p.Initiator != InitiatorCustomer {
		t.Fatalf("first-schema stream: %+v", p)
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
	if _, err := Decide(Payment{}, RecordTimeout{AttemptID: uuid.New()}); !errors.Is(err, ErrInvalidTransition) {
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
		InquiryInconclusive{AttemptID: uuid.New(), Number: 2, Result: "pending"},
		RiskAssessed{Risk: Risk{Decision: RiskDecline, Hits: []RuleHit{{Rule: "blocklist", Version: 1}}}},
		PaymentCreated{PaymentID: uuid.New(), MerchantID: "m", Amount: money.New(1, money.USD), CardToken: "t",
			Card: CardSummary{Last4: "4242", Brand: "visa"}, Customer: Customer{Email: "a@b.c", IP: "1.2.3.4", DeviceID: "d"}},
		ReversalStarted{AttemptID: uuid.New()},
		AttemptReversed{AttemptID: uuid.New()},
		AuthenticationRequired{Challenge: Challenge{ID: "ch_1", URL: "http://acs/ch_1", ExpiresAt: time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)}, Reason: AuthReasonIssuer},
		AuthenticationCompleted{ChallengeID: "ch_1", Result: AuthAuthenticated},
	}
	for _, e := range events {
		typ, payload, err := Encode(e)
		if err != nil {
			t.Fatal(err)
		}
		got, _, err := Decode(typ, SchemaVersion(typ), payload)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, e) {
			t.Fatalf("round trip %s: got %#v, want %#v", typ, got, e)
		}
	}
	if _, _, err := Decode("Nope", 1, []byte(`{}`)); err == nil {
		t.Fatal("unknown type must fail")
	}
}

// Random command sequences: whatever Decide accepts, the attempt and refund invariants hold,
// replaying the events rebuilds the same state, and Decide is deterministic.
func TestInvariantsProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		total := rapid.Int64Range(1, 100_000).Draw(t, "amount")
		banks := []string{"bank_a", "bank_b", "bank_c"}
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
				if started, ok := e.(RefundStarted); ok {
					left, _ := p.Refundable()
					if p.HasOpenDispute() || started.Amount.Minor > left.Minor {
						t.Fatalf("refund of %d started with %d left and disputes %+v", started.Amount.Minor, left.Minor, p.Disputes)
					}
				}
				p = Apply(p, e)
				history = append(history, e)
			}
		}
		risk := rapid.SampledFrom([]Risk{
			{Decision: RiskApprove},
			{Decision: RiskChallenge},
			{Decision: RiskApprove, Unavailable: true},
			{Decision: RiskDecline, Hits: []RuleHit{{Rule: "device_card_velocity", Version: 1}}},
			{Decision: RiskDecline, Unavailable: true},
		}).Draw(t, "risk")
		cardDecline := rapid.SampledFrom([]string{"", "", CodeCardNotFound, CodeVaultUnavailable}).Draw(t, "card_decline")
		var challenge *Challenge
		if rapid.Bool().Draw(t, "acs answers") {
			challenge = &Challenge{ID: uuid.NewString()}
		}
		apply(Create{PaymentID: uuid.New(), AttemptID: uuid.New(), MerchantID: "m", Initiator: InitiatorCustomer,
			Amount: money.New(total, money.USD), CardToken: "tok", Bank: "bank_a", Risk: risk, CardDecline: cardDecline, Challenge: challenge})
		if (risk.Decision == RiskDecline || cardDecline != "") && (p.Status != StatusDeclined || len(p.Attempts) != 0) {
			t.Fatalf("a decline at create must end the payment before any attempt: %+v", p)
		}

		steps := rapid.IntRange(0, 40).Draw(t, "steps")
		for range steps {
			// Mostly the current attempt, sometimes an older one, as a late answer would be.
			id := p.Attempt().ID
			if len(p.Attempts) > 0 && rapid.IntRange(0, 4).Draw(t, "stale") == 0 {
				id = rapid.SampledFrom(p.Attempts).Draw(t, "older").ID
			}
			switch rapid.IntRange(0, 12).Draw(t, "cmd") {
			case 11:
				if rapid.Bool().Draw(t, "acs answers step-up") {
					apply(RecordDecline{AttemptID: id, Code: CodeAuthenticationRequired, StepUp: &Challenge{ID: uuid.NewString()}})
				} else {
					apply(RecordDecline{AttemptID: id, Code: CodeAuthenticationRequired, StepUpUnavailable: true})
				}
			case 12:
				if p.Authentication != nil {
					result := rapid.SampledFrom([]string{AuthAuthenticated, AuthFailed, AuthAbandoned}).Draw(t, "auth result")
					apply(CompleteAuthentication{ChallengeID: p.Authentication.ID, Result: result, Next: *next(rapid.SampledFrom(banks).Draw(t, "auth bank"))})
				}
			case 0:
				apply(RecordApproval{AttemptID: id, BankRef: "r", Pricing: pricing})
			case 1:
				var nxt *NextAttempt
				if rapid.Bool().Draw(t, "offer next") {
					nxt = next(rapid.SampledFrom(banks).Draw(t, "bank"))
				}
				code := rapid.SampledFrom([]string{"do_not_honor", "insufficient_funds", "stolen_card", "processing_error"}).Draw(t, "code")
				apply(RecordDecline{AttemptID: id, Code: code, Next: nxt})
			case 2:
				apply(RecordTimeout{AttemptID: id})
			case 3:
				apply(RecordInquiry{AttemptID: id, Result: "pending", Reverse: rapid.Bool().Draw(t, "reverse")})
			case 4:
				apply(RecordReversal{AttemptID: id})
			case 5:
				var amt *money.Amount
				if rapid.Bool().Draw(t, "explicit") {
					amt = amount(rapid.Int64Range(-5, total+5).Draw(t, "refund"))
				}
				apply(StartRefund{RefundID: uuid.New(), Amount: amt})
			case 6, 7, 8:
				if r, ok := p.PendingRefund(); ok {
					apply(RecordRefundResult{RefundID: r.ID, Completed: rapid.Bool().Draw(t, "completed")})
				}
			case 9, 10:
				// The bank disputes at most what it still holds, as bank-sim does.
				id := uuid.New()
				if len(p.Disputes) > 0 && rapid.Bool().Draw(t, "known dispute") {
					id = rapid.SampledFrom(p.Disputes).Draw(t, "dispute").ID
				}
				left, _ := p.Refundable()
				if left.Minor > 0 {
					outcome := rapid.SampledFrom([]DisputeStatus{DisputeOpen, DisputeWon, DisputeLost}).Draw(t, "outcome")
					apply(RecordDispute{DisputeID: id, Amount: *amount(rapid.Int64Range(1, left.Minor).Draw(t, "disputed")), Outcome: outcome})
				}
			}
			checkAttempts(t, p)
			checkRefunds(t, p)
			checkDisputes(t, p)
			if !reflect.DeepEqual(Rebuild(history), p) {
				t.Fatal("replaying history does not rebuild the state")
			}
		}
	})
}

func checkAttempts(t *rapid.T, p Payment) {
	approved, seen := 0, map[string]bool{}
	for i, a := range p.Attempts {
		// After a passed 3DS the payment charges again, possibly on a bank it tried before.
		if seen[a.Bank] && p.Authenticated() == "" {
			t.Fatalf("bank %s tried twice", a.Bank)
		}
		seen[a.Bank] = true
		if a.Status == AttemptStatusApproved {
			approved++
		}
		if i < len(p.Attempts)-1 && (a.Status != AttemptStatusDeclined || a.Inquiries > 0) {
			t.Fatalf("attempt %d is %s after %d inquiries but a later one exists", i, a.Status, a.Inquiries)
		}
	}
	if approved > 1 {
		t.Fatalf("%d approved attempts", approved)
	}
	captured := p.Status == StatusCaptured || p.Status == StatusPartiallyRefunded || p.Status == StatusRefunded
	if captured != (approved == 1) {
		t.Fatalf("status %s with %d approved attempts", p.Status, approved)
	}
	if p.Status == StatusDeclined && p.Decline == nil {
		t.Fatal("declined without a decline")
	}
	if (p.Status == StatusRequiresAction) != (p.Authentication != nil && p.Authentication.Result == "" && p.Decline == nil) {
		t.Fatalf("status %s with authentication %+v", p.Status, p.Authentication)
	}
	if p.Status == StatusRequiresAction && p.Initiator != InitiatorCustomer {
		t.Fatal("a merchant-initiated payment waits for a cardholder")
	}
}

func checkDisputes(t *rapid.T, p Payment) {
	seen := map[uuid.UUID]bool{}
	for _, d := range p.Disputes {
		if seen[d.ID] {
			t.Fatalf("dispute %s recorded twice", d.ID)
		}
		seen[d.ID] = true
	}
}

func checkRefunds(t *rapid.T, p Payment) {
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
}

// Streams from before failover (one attempt, no initiator) rebuild with the attempt in
// Attempts, the payment-level decline set, and a timed-out attempt still open to inquiry.
func TestStage1StreamsRebuild(t *testing.T) {
	const (
		created         = `{"payment_id":"0193a6f2-6b0d-7e11-8a2c-1b2c3d4e5f60","merchant_id":"m_old","amount":{"minor":1099,"currency":"USD"},"card_token":"tok_ok"}`
		started         = `{"attempt_id":"0193a6f2-7b9a-7c3d-b1e4-5a6b7c8d9e0f","bank":"bank_a"}`
		approved        = `{"attempt_id":"0193a6f2-7b9a-7c3d-b1e4-5a6b7c8d9e0f","bank_ref":"br_1"}`
		captured        = `{"amount":{"minor":1099,"currency":"USD"},"fee":{"minor":62,"currency":"USD"}}`
		declinedAttempt = `{"attempt_id":"0193a6f2-7b9a-7c3d-b1e4-5a6b7c8d9e0f","decline":{"category":"hard","code":"stolen_card","bank":"bank_a"}}`
		declined        = `{"decline":{"category":"hard","code":"stolen_card","bank":"bank_a"}}`
		timedOut        = `{"attempt_id":"0193a6f2-7b9a-7c3d-b1e4-5a6b7c8d9e0f"}`
	)
	rebuild := func(stream ...[2]string) Payment {
		t.Helper()
		var events []Event
		for _, e := range stream {
			ev, _, err := Decode(e[0], 1, []byte(e[1]))
			if err != nil {
				t.Fatal(err)
			}
			events = append(events, ev)
		}
		return Rebuild(events)
	}
	head := [][2]string{{"PaymentCreated", created}, {"AttemptStarted", started}}

	p := rebuild(append(head, [2]string{"AttemptApproved", approved}, [2]string{"PaymentCaptured", captured})...)
	if a, ok := p.ApprovedAttempt(); p.Status != StatusCaptured || p.Initiator != InitiatorCustomer || len(p.Attempts) != 1 ||
		!ok || a.Bank != "bank_a" || a.BankRef != "br_1" || p.Fee != money.New(62, money.USD) {
		t.Fatalf("captured stream: %+v", p)
	}

	p = rebuild(append(head, [2]string{"AttemptDeclined", declinedAttempt}, [2]string{"PaymentDeclined", declined})...)
	if p.Status != StatusDeclined || p.Decline == nil || p.Decline.Code != "stolen_card" || p.Attempt().Decline == nil {
		t.Fatalf("declined stream: %+v", p)
	}

	p = rebuild(append(head, [2]string{"AttemptTimedOut", timedOut})...)
	if p.Status != StatusProcessing || p.Attempt().Status != AttemptStatusTimedOut {
		t.Fatalf("timed-out stream: %+v", p)
	}
	if _, err := Decide(p, RecordInquiry{AttemptID: p.Attempt().ID, Result: "pending"}); err != nil {
		t.Fatalf("a first-schema timeout can be inquired: %v", err)
	}
}

func TestDisputeBlocksRefundsAndALossReducesWhatIsLeft(t *testing.T) {
	p := captured(t, 1000)
	dispute := uuid.New()
	events, err := Decide(p, RecordDispute{DisputeID: dispute, Amount: money.New(600, money.USD), Outcome: DisputeOpen})
	if err != nil || len(events) != 1 {
		t.Fatalf("open: %v %v", events, err)
	}
	p = Apply(p, events[0])
	if again, _ := Decide(p, RecordDispute{DisputeID: dispute, Amount: money.New(600, money.USD), Outcome: DisputeOpen}); len(again) != 0 {
		t.Fatalf("repeated open: %v", again)
	}
	if _, err = Decide(p, StartRefund{RefundID: uuid.New()}); !errors.Is(err, ErrPaymentDisputed) {
		t.Fatalf("refund while disputed: %v", err)
	}
	lost, err := Decide(p, RecordDispute{DisputeID: dispute, Amount: money.New(600, money.USD), Outcome: DisputeLost})
	if err != nil || len(lost) != 1 {
		t.Fatalf("lost: %v %v", lost, err)
	}
	for _, e := range lost {
		p = Apply(p, e)
	}
	if again, _ := Decide(p, RecordDispute{DisputeID: dispute, Amount: money.New(600, money.USD), Outcome: DisputeLost}); len(again) != 0 {
		t.Fatalf("repeated lost: %v", again)
	}
	if _, err = Decide(p, StartRefund{RefundID: uuid.New(), Amount: amount(401)}); !errors.Is(err, ErrRefundExceedsCaptured) {
		t.Fatalf("refund above what is left: %v", err)
	}
	refund, err := Decide(p, StartRefund{RefundID: uuid.New()})
	if err != nil || refund[0].(RefundStarted).Amount.Minor != 400 {
		t.Fatalf("refund of the rest: %v %v", refund, err)
	}

	// An outcome for a dispute payments has not seen yet records it opened and closed.
	won, err := Decide(p, RecordDispute{DisputeID: uuid.New(), Amount: money.New(100, money.USD), Outcome: DisputeWon})
	if err != nil || len(won) != 2 {
		t.Fatalf("won without opened: %v %v", won, err)
	}
	if _, err := Decide(p, RecordDispute{DisputeID: uuid.New(), Amount: money.New(100, money.EUR), Outcome: DisputeOpen}); err == nil {
		t.Fatal("dispute in another currency accepted")
	}
}

func challenged(t *testing.T) Payment {
	t.Helper()
	p := mustDecide(t, Payment{}, Create{
		PaymentID: uuid.New(), AttemptID: uuid.New(), MerchantID: "m_1", Initiator: InitiatorCustomer,
		Amount: money.New(1000, money.USD), CardToken: "tok_ok", Bank: "bank_a", Risk: Risk{Decision: RiskChallenge},
		Challenge: &Challenge{ID: "ch_risk", URL: "http://acs/ch_risk"},
	})
	if p.Status != StatusRequiresAction || len(p.Attempts) != 0 || p.Authentication.Reason != AuthReasonRisk {
		t.Fatalf("after a challenge decision: %+v", p)
	}
	return p
}

func TestChallengePassedCharges(t *testing.T) {
	p := challenged(t)
	if _, err := Decide(p, CompleteAuthentication{ChallengeID: "other", Result: AuthAuthenticated, Next: *next("bank_a")}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("another challenge: %v", err)
	}
	p = mustDecide(t, p, CompleteAuthentication{ChallengeID: "ch_risk", Result: AuthAuthenticated, Next: *next("bank_a")})
	if p.Status != StatusProcessing || p.Attempt().Status != AttemptStatusStarted || p.Authenticated() != "ch_risk" {
		t.Fatalf("after a pass: %+v", p)
	}
	if _, err := Decide(p, CompleteAuthentication{ChallengeID: "ch_risk", Result: AuthAuthenticated, Next: *next("bank_b")}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("a second completion: %v", err)
	}
	p = mustDecide(t, p, RecordApproval{AttemptID: p.Attempt().ID, BankRef: "ref", Pricing: pricing})
	if p.Status != StatusCaptured {
		t.Fatalf("after approval: %s", p.Status)
	}
}

func TestChallengeFailedOrAbandoned(t *testing.T) {
	for _, tt := range []struct {
		result string
		code   string
		cat    DeclineCategory
	}{
		{AuthFailed, CodeAuthenticationFailed, DeclineHard},
		{AuthAbandoned, CodeAuthenticationAbandoned, DeclineSoft},
	} {
		p := mustDecide(t, challenged(t), CompleteAuthentication{ChallengeID: "ch_risk", Result: tt.result})
		if p.Status != StatusDeclined || p.Decline.Code != tt.code || p.Decline.Category != tt.cat || len(p.Attempts) != 0 {
			t.Fatalf("%s: %+v", tt.result, p)
		}
	}
}

func TestChallengeWithoutACSDeclines(t *testing.T) {
	p := mustDecide(t, Payment{}, Create{
		PaymentID: uuid.New(), AttemptID: uuid.New(), MerchantID: "m_1", Initiator: InitiatorCustomer,
		Amount: money.New(1000, money.USD), CardToken: "tok_ok", Bank: "bank_a", Risk: Risk{Decision: RiskChallenge},
	})
	if p.Status != StatusDeclined || p.Decline.Code != CodeAuthenticationUnavailable || p.Decline.Category != DeclineSoft {
		t.Fatalf("%+v", p)
	}
	if _, err := Decide(Payment{}, Create{PaymentID: uuid.New(), MerchantID: "m", Initiator: InitiatorMerchant,
		Amount: money.New(1, money.USD), Risk: Risk{Decision: RiskChallenge}, Challenge: &Challenge{ID: "x"}}); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("challenge on a renewal: %v", err)
	}
}

func TestIssuerStepUp(t *testing.T) {
	p := newPayment(t, 1000)
	p.Initiator = InitiatorCustomer
	first := p.Attempt().ID
	p = mustDecide(t, p, RecordDecline{AttemptID: first, Code: CodeAuthenticationRequired, Next: next("bank_b"), StepUp: &Challenge{ID: "ch_issuer"}})
	if p.Status != StatusRequiresAction || p.Authentication.Reason != AuthReasonIssuer || len(p.Attempts) != 1 {
		t.Fatalf("step-up must wait for the customer, not fail over: %+v", p)
	}
	p = mustDecide(t, p, CompleteAuthentication{ChallengeID: "ch_issuer", Result: AuthAuthenticated, Next: *next("bank_a")})
	p = mustDecide(t, p, RecordDecline{AttemptID: p.Attempt().ID, Code: CodeAuthenticationRequired, StepUp: &Challenge{ID: "ch_again"}})
	if p.Status != StatusDeclined || p.Decline.Code != CodeAuthenticationRequired || p.Decline.Category != DeclineHard {
		t.Fatalf("a second demand after a pass is final: %+v", p)
	}

	mit := newPayment(t, 1000)
	mit.Initiator = InitiatorMerchant
	mit = mustDecide(t, mit, RecordDecline{AttemptID: mit.Attempt().ID, Code: CodeAuthenticationRequired, StepUp: &Challenge{ID: "ch_mit"}})
	if mit.Status != StatusDeclined || mit.Decline.Category != DeclineHard {
		t.Fatalf("a renewal cannot step up: %+v", mit)
	}
}

func TestIssuerStepUpAfterTimeoutOrInquiryIsFinal(t *testing.T) {
	cases := map[string]func(Payment) Payment{
		"timed out": func(p Payment) Payment { return mustDecide(t, p, RecordTimeout{AttemptID: p.Attempt().ID}) },
		"inquired": func(p Payment) Payment {
			return mustDecide(t, p, RecordInquiry{AttemptID: p.Attempt().ID, Result: "unknown"})
		},
	}
	for name, before := range cases {
		t.Run(name, func(t *testing.T) {
			p := newPayment(t, 1000)
			p.Initiator = InitiatorCustomer
			p = before(p)
			p = mustDecide(t, p, RecordDecline{AttemptID: p.Attempt().ID, Code: CodeAuthenticationRequired, StepUp: &Challenge{ID: "ch_late"}})
			if p.Status != StatusDeclined || p.Decline.Code != CodeAuthenticationRequired || p.Authentication != nil || len(p.Attempts) != 1 {
				t.Fatalf("the customer has left: declined without a challenge, got %+v", p)
			}
		})
	}
}

func TestIssuerStepUpWithoutACS(t *testing.T) {
	p := newPayment(t, 1000)
	p.Initiator = InitiatorCustomer
	p = mustDecide(t, p, RecordDecline{AttemptID: p.Attempt().ID, Code: CodeAuthenticationRequired, Next: next("bank_b"), StepUpUnavailable: true})
	if p.Status != StatusDeclined || p.Decline.Code != CodeAuthenticationUnavailable || p.Decline.Category != DeclineSoft || len(p.Attempts) != 1 {
		t.Fatalf("a step-up the ACS cannot start declines authentication_unavailable without failover: %+v", p)
	}

	mit := newPayment(t, 1000)
	mit.Initiator = InitiatorMerchant
	mit = mustDecide(t, mit, RecordDecline{AttemptID: mit.Attempt().ID, Code: CodeAuthenticationRequired, StepUpUnavailable: true})
	if mit.Decline.Code != CodeAuthenticationRequired || mit.Decline.Category != DeclineHard {
		t.Fatalf("a renewal stays a hard authentication_required: %+v", mit)
	}
}
