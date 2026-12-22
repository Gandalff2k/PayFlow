package domain

import (
	"fmt"
	"slices"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Command interface {
	commandName() string
}

// Ids come in commands so Decide stays deterministic; AttemptID doubles as the bank's
// idempotency key.
type Create struct {
	PaymentID   uuid.UUID
	AttemptID   uuid.UUID
	MerchantID  string
	Amount      money.Amount
	CardToken   string
	Card        CardSummary
	Description string
	Customer    Customer
	// Bank is the first bank to try; unused when Risk declines. "" when no bank can be tried now.
	Bank      string
	Initiator Initiator
	// CardDecline is set when vault did not resolve the token (card_not_found, vault_unavailable);
	// Risk is then unused, because antifraud was never asked.
	CardDecline string
	Risk        Risk
	// Challenge is the 3DS challenge created when Risk asks for one; nil if the ACS could not
	// create it.
	Challenge *Challenge
	// Renewals only.
	SubscriptionID *uuid.UUID
	RenewalID      *uuid.UUID
}

type Pricing struct {
	BPS        int64
	FixedMinor int64
}

// The attempt commands name the attempt they report on and are refused for any other: a late
// answer about an older attempt never lands on a newer one.
type RecordApproval struct {
	AttemptID uuid.UUID
	BankRef   string
	Pricing   Pricing
}

// RecordDecline with Next fails over to that attempt when the code allows it and the attempt was
// answered directly (not through an inquiry); otherwise the payment is declined.
type RecordDecline struct {
	AttemptID uuid.UUID
	Code      string
	Next      *NextAttempt
	// StepUp is the challenge for an issuer's authentication_required on a customer-initiated
	// payment that has not been challenged yet.
	StepUp *Challenge
	// StepUpUnavailable: a step-up was due but the ACS could not create the challenge. The payment
	// is declined authentication_unavailable (soft), as when antifraud's challenge cannot start.
	StepUpUnavailable bool
}

// CompleteAuthentication records how the payment's challenge ended. After a pass the payment
// charges again, as Next; after a fail or with no answer it is declined.
type CompleteAuthentication struct {
	ChallengeID string
	Result      string
	Next        NextAttempt
}

type NextAttempt struct {
	AttemptID uuid.UUID
	Bank      string
}

type RecordTimeout struct {
	AttemptID uuid.UUID
}

// RecordInquiry records an inquiry the bank could not answer; Reverse when it was the last one.
type RecordInquiry struct {
	AttemptID uuid.UUID
	Result    string
	Reverse   bool
}

type RecordReversal struct {
	AttemptID uuid.UUID
}

// StartRefund with a nil Amount refunds whatever is left.
type StartRefund struct {
	RefundID uuid.UUID
	Amount   *money.Amount
	Reason   string
}

type RecordRefundResult struct {
	RefundID    uuid.UUID
	Completed   bool
	BankRef     string
	FailureCode string
}

// RecordDispute is a dispute's state as disputes announced it: Outcome is DisputeOpen for
// dispute.opened, won or lost for the outcome. Repeats change nothing, and an outcome for a
// dispute not seen yet records both, so redelivery and order do not matter.
type RecordDispute struct {
	DisputeID uuid.UUID
	Amount    money.Amount
	Outcome   DisputeStatus
}

func (Create) commandName() string                 { return "Create" }
func (RecordDispute) commandName() string          { return "RecordDispute" }
func (CompleteAuthentication) commandName() string { return "CompleteAuthentication" }
func (RecordApproval) commandName() string         { return "RecordApproval" }
func (RecordDecline) commandName() string          { return "RecordDecline" }
func (RecordTimeout) commandName() string          { return "RecordTimeout" }
func (RecordInquiry) commandName() string          { return "RecordInquiry" }
func (RecordReversal) commandName() string         { return "RecordReversal" }
func (StartRefund) commandName() string            { return "StartRefund" }
func (RecordRefundResult) commandName() string     { return "RecordRefundResult" }

func Decide(p Payment, cmd Command) ([]Event, error) {
	if _, isCreate := cmd.(Create); !isCreate && !p.Exists() {
		return nil, fmt.Errorf("%w: %s on a payment that does not exist", ErrInvalidTransition, cmd.commandName())
	}
	switch c := cmd.(type) {
	case Create:
		return decideCreate(p, c)
	case RecordApproval:
		return decideApproval(p, c)
	case RecordDecline:
		return decideDecline(p, c)
	case RecordTimeout:
		if err := requireAttempt(p, c, c.AttemptID, AttemptStatusStarted); err != nil {
			return nil, err
		}
		return []Event{AttemptTimedOut(c)}, nil
	case RecordInquiry:
		a := p.Attempt()
		if err := requireAttempt(p, c, c.AttemptID, AttemptStatusStarted, AttemptStatusTimedOut); err != nil {
			return nil, err
		}
		events := []Event{InquiryInconclusive{AttemptID: a.ID, Number: a.Inquiries + 1, Result: c.Result}}
		if c.Reverse {
			events = append(events, ReversalStarted{AttemptID: a.ID})
		}
		return events, nil
	case RecordReversal:
		a := p.Attempt()
		if err := requireAttempt(p, c, c.AttemptID, AttemptStatusReversing); err != nil {
			return nil, err
		}
		return []Event{
			AttemptReversed{AttemptID: a.ID},
			PaymentDeclined{Decline: Decline{Category: DeclineSoft, Code: CodeBankTimeout, Bank: a.Bank}},
		}, nil
	case StartRefund:
		return decideStartRefund(p, c)
	case RecordRefundResult:
		return decideRefundResult(p, c)
	case RecordDispute:
		return decideDispute(p, c)
	case CompleteAuthentication:
		return decideAuthentication(p, c)
	default:
		return nil, fmt.Errorf("%w: unknown command %T", ErrInvalidTransition, cmd)
	}
}

func decideCreate(p Payment, c Create) ([]Event, error) {
	if p.Exists() {
		return nil, fmt.Errorf("%w: payment %s already exists", ErrInvalidTransition, p.ID)
	}
	if !c.Amount.IsPositive() {
		return nil, ErrInvalidAmount
	}
	created := PaymentCreated{
		PaymentID:      c.PaymentID,
		MerchantID:     c.MerchantID,
		Amount:         c.Amount,
		CardToken:      c.CardToken,
		Card:           c.Card,
		Description:    c.Description,
		Customer:       c.Customer,
		Initiator:      c.Initiator,
		SubscriptionID: c.SubscriptionID,
		RenewalID:      c.RenewalID,
	}
	if c.CardDecline != "" {
		return []Event{created, PaymentDeclined{Decline: Decline{Category: CategorizeDecline(c.CardDecline), Code: c.CardDecline}}}, nil
	}
	assessed := RiskAssessed{Risk: c.Risk}
	switch c.Risk.Decision {
	case RiskApprove:
		if c.Bank == "" {
			// Every bank's breaker is open or its bulkhead full: declined at once, soft,
			// with no bank to name, so the merchant may retry.
			return []Event{created, assessed, PaymentDeclined{Decline: Decline{Category: DeclineSoft, Code: CodeProcessingError}}}, nil
		}
		return []Event{created, assessed, AttemptStarted{AttemptID: c.AttemptID, Bank: c.Bank}}, nil
	case RiskChallenge:
		if c.Initiator != InitiatorCustomer {
			return nil, fmt.Errorf("%w: challenge for a %s-initiated payment", ErrInvalidTransition, c.Initiator)
		}
		if c.Challenge == nil {
			return []Event{created, assessed, PaymentDeclined{Decline: Decline{Category: DeclineSoft, Code: CodeAuthenticationUnavailable}}}, nil
		}
		return []Event{created, assessed, AuthenticationRequired{Challenge: *c.Challenge, Reason: AuthReasonRisk}}, nil
	case RiskDecline:
		// Never reaches a bank, so there is no bank to name and nothing to fail over.
		decline := Decline{Category: DeclineHard, Code: CodeFraudSuspected}
		if c.Risk.Unavailable {
			decline = Decline{Category: DeclineSoft, Code: CodeRiskUnavailable}
		}
		return []Event{created, assessed, PaymentDeclined{Decline: decline}}, nil
	default:
		return nil, fmt.Errorf("%w: risk decision %q", ErrInvalidTransition, c.Risk.Decision)
	}
}

func decideApproval(p Payment, c RecordApproval) ([]Event, error) {
	if err := requireAttempt(p, c, c.AttemptID, AttemptStatusStarted, AttemptStatusTimedOut); err != nil {
		return nil, err
	}
	fee, err := money.Fee(p.Amount, c.Pricing.BPS, c.Pricing.FixedMinor)
	if err != nil {
		return nil, fmt.Errorf("fee: %w", err)
	}
	return []Event{
		AttemptApproved{AttemptID: c.AttemptID, BankRef: c.BankRef},
		PaymentCaptured{Amount: p.Amount, Fee: fee},
	}, nil
}

func decideDecline(p Payment, c RecordDecline) ([]Event, error) {
	a := p.Attempt()
	if err := requireAttempt(p, c, c.AttemptID, AttemptStatusStarted, AttemptStatusTimedOut); err != nil {
		return nil, err
	}
	decline := Decline{Category: CategorizeDecline(c.Code), Code: c.Code, Bank: a.Bank}
	declined := AttemptDeclined{AttemptID: a.ID, Decline: decline}
	// After a timeout or an inquiry (a crashed attempt is inquired while still started) the time
	// budget is spent and the customer has left with "processing", so the decline is final.
	final := a.Status != AttemptStatusStarted || a.Inquiries > 0
	// The issuer wants the cardholder, so another bank would answer the same: step up instead of
	// failing over, once, and only with a cardholder present.
	if !final && c.Code == CodeAuthenticationRequired && p.Initiator == InitiatorCustomer && p.Authentication == nil {
		switch {
		case c.StepUp != nil:
			return []Event{declined, AuthenticationRequired{Challenge: *c.StepUp, Reason: AuthReasonIssuer}}, nil
		case c.StepUpUnavailable:
			unavailable := Decline{Category: DeclineSoft, Code: CodeAuthenticationUnavailable, Bank: a.Bank}
			return []Event{declined, PaymentDeclined{Decline: unavailable}}, nil
		}
	}
	if !final && c.Next != nil && FailsOver(c.Code) {
		if slices.Contains(p.TriedBanks(), c.Next.Bank) {
			return nil, fmt.Errorf("%w: bank %s already tried", ErrInvalidTransition, c.Next.Bank)
		}
		return []Event{declined, AttemptStarted{AttemptID: c.Next.AttemptID, Bank: c.Next.Bank}}, nil
	}
	return []Event{declined, PaymentDeclined{Decline: decline}}, nil
}

func decideAuthentication(p Payment, c CompleteAuthentication) ([]Event, error) {
	if p.Status != StatusRequiresAction || p.Authentication == nil || p.Authentication.ID != c.ChallengeID {
		return nil, fmt.Errorf("%w: authentication of challenge %s on a %s payment", ErrInvalidTransition, c.ChallengeID, p.Status)
	}
	completed := AuthenticationCompleted{ChallengeID: c.ChallengeID, Result: c.Result}
	switch c.Result {
	case AuthAuthenticated:
		return []Event{completed, AttemptStarted{AttemptID: c.Next.AttemptID, Bank: c.Next.Bank}}, nil
	case AuthFailed:
		return []Event{completed, PaymentDeclined{Decline: Decline{Category: DeclineHard, Code: CodeAuthenticationFailed}}}, nil
	case AuthAbandoned:
		return []Event{completed, PaymentDeclined{Decline: Decline{Category: DeclineSoft, Code: CodeAuthenticationAbandoned}}}, nil
	default:
		return nil, fmt.Errorf("%w: authentication result %q", ErrInvalidTransition, c.Result)
	}
}

func decideStartRefund(p Payment, c StartRefund) ([]Event, error) {
	if p.Status != StatusCaptured && p.Status != StatusPartiallyRefunded {
		return nil, fmt.Errorf("%w: status %s", ErrNotRefundable, p.Status)
	}
	// The bank already took the money back for the customer; a refund now would pay them twice.
	if p.HasOpenDispute() {
		return nil, ErrPaymentDisputed
	}
	if pending, ok := p.PendingRefund(); ok {
		return nil, fmt.Errorf("%w: %s", ErrRefundInProgress, pending.ID)
	}
	remaining, err := p.Refundable()
	if err != nil {
		return nil, err
	}
	if !remaining.IsPositive() {
		return nil, fmt.Errorf("%w: nothing left after refunds and lost disputes", ErrNotRefundable)
	}
	amount := remaining
	if c.Amount != nil {
		amount = *c.Amount
	}
	cmp, err := amount.Cmp(remaining)
	if err != nil {
		return nil, err
	}
	if !amount.IsPositive() {
		return nil, ErrInvalidAmount
	}
	if cmp > 0 {
		return nil, fmt.Errorf("%w: %s requested, %s left", ErrRefundExceedsCaptured, amount, remaining)
	}
	return []Event{RefundStarted{RefundID: c.RefundID, Amount: amount, Reason: c.Reason}}, nil
}

func decideDispute(p Payment, c RecordDispute) ([]Event, error) {
	if p.Status == StatusProcessing || p.Status == StatusRequiresAction || p.Status == StatusDeclined {
		return nil, fmt.Errorf("%w: dispute on a %s payment", ErrInvalidTransition, p.Status)
	}
	if c.Outcome != DisputeOpen && c.Outcome != DisputeWon && c.Outcome != DisputeLost {
		return nil, fmt.Errorf("%w: dispute outcome %q", ErrInvalidTransition, c.Outcome)
	}
	if c.Amount.Currency != p.Amount.Currency || !c.Amount.IsPositive() {
		return nil, fmt.Errorf("%w: dispute amount %s on a %s payment", ErrInvalidAmount, c.Amount, p.Amount.Currency)
	}
	var events []Event
	known, found := p.Dispute(c.DisputeID)
	if !found {
		events = append(events, DisputeOpened{DisputeID: c.DisputeID, Amount: c.Amount})
	}
	if c.Outcome != DisputeOpen && (!found || known.Status == DisputeOpen) {
		events = append(events, DisputeClosed{DisputeID: c.DisputeID, Outcome: c.Outcome})
	}
	return events, nil
}

func decideRefundResult(p Payment, c RecordRefundResult) ([]Event, error) {
	r, ok := p.Refund(c.RefundID)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownRefund, c.RefundID)
	}
	if r.Status != RefundStatusPending {
		return nil, fmt.Errorf("%w: refund %s is %s", ErrInvalidTransition, r.ID, r.Status)
	}
	if c.Completed {
		return []Event{RefundCompleted{RefundID: r.ID, Amount: r.Amount, BankRef: c.BankRef}}, nil
	}
	return []Event{RefundFailed{RefundID: r.ID, Code: c.FailureCode}}, nil
}

func requireAttempt(p Payment, cmd Command, id uuid.UUID, allowed ...AttemptStatus) error {
	a := p.Attempt()
	if a.ID != id {
		return fmt.Errorf("%w: %s for attempt %s, current is %s", ErrInvalidTransition, cmd.commandName(), id, a.ID)
	}
	if !slices.Contains(allowed, a.Status) {
		return fmt.Errorf("%w: %s with attempt %s", ErrInvalidTransition, cmd.commandName(), a.Status)
	}
	return nil
}

func CategorizeDecline(code string) DeclineCategory {
	switch code {
	case "insufficient_funds", "do_not_honor", "processing_error", CodeBankUnreachable, CodeBankTimeout, CodeRiskUnavailable,
		CodeVaultUnavailable, CodeAuthenticationAbandoned, CodeAuthenticationUnavailable:
		return DeclineSoft
	default:
		return DeclineHard
	}
}

// FailsOver lists the declines another bank may not give: the bank's own failure, or a generic
// refusal that is often its routing or risk setting. An issuer's answer such as insufficient
// funds is the same through every acquirer.
func FailsOver(code string) bool {
	switch code {
	case "do_not_honor", "processing_error", CodeBankUnreachable:
		return true
	default:
		return false
	}
}

// Apply never fails: Decide has already checked every event it produced, and a stored stream
// only contains events Decide produced.
func Apply(p Payment, e Event) Payment {
	p.Version++
	switch ev := e.(type) {
	case PaymentCreated:
		p.ID = ev.PaymentID
		p.MerchantID = ev.MerchantID
		p.Amount = ev.Amount
		p.CardToken = ev.CardToken
		p.Card = ev.Card
		p.Description = ev.Description
		p.Customer = ev.Customer
		p.CustomerSealed = ev.CustomerSealed
		p.Initiator = ev.Initiator
		if p.Initiator == "" {
			p.Initiator = InitiatorCustomer
		}
		if ev.SubscriptionID != nil {
			p.SubscriptionID = *ev.SubscriptionID
		}
		if ev.RenewalID != nil {
			p.RenewalID = *ev.RenewalID
		}
		p.Status = StatusProcessing
		p.Fee = money.Zero(ev.Amount.Currency)
		p.Refunded = money.Zero(ev.Amount.Currency)
	case RiskAssessed:
		risk := ev.Risk
		risk.Hits = slices.Clone(ev.Hits)
		p.Risk = &risk
	case AttemptStarted:
		p.Attempts = append(slices.Clone(p.Attempts), Attempt{ID: ev.AttemptID, Bank: ev.Bank, Status: AttemptStatusStarted})
	case AttemptApproved:
		p.Attempts = updateAttempt(p.Attempts, ev.AttemptID, func(a *Attempt) {
			a.Status = AttemptStatusApproved
			a.BankRef = ev.BankRef
		})
	case AttemptDeclined:
		p.Attempts = updateAttempt(p.Attempts, ev.AttemptID, func(a *Attempt) {
			a.Status = AttemptStatusDeclined
			decline := ev.Decline
			a.Decline = &decline
		})
	case AttemptTimedOut:
		p.Attempts = updateAttempt(p.Attempts, ev.AttemptID, func(a *Attempt) { a.Status = AttemptStatusTimedOut })
	case InquiryInconclusive:
		p.Attempts = updateAttempt(p.Attempts, ev.AttemptID, func(a *Attempt) { a.Inquiries = ev.Number })
	case ReversalStarted:
		p.Attempts = updateAttempt(p.Attempts, ev.AttemptID, func(a *Attempt) { a.Status = AttemptStatusReversing })
	case AttemptReversed:
		p.Attempts = updateAttempt(p.Attempts, ev.AttemptID, func(a *Attempt) { a.Status = AttemptStatusReversed })
	case PaymentCaptured:
		p.Status = StatusCaptured
		p.Fee = ev.Fee
	case PaymentDeclined:
		p.Status = StatusDeclined
		decline := ev.Decline
		p.Decline = &decline
	case RefundStarted:
		p.Refunds = append(slices.Clone(p.Refunds), Refund{
			ID: ev.RefundID, Amount: ev.Amount, Reason: ev.Reason, Status: RefundStatusPending,
		})
	case RefundCompleted:
		p.Refunds = updateRefund(p.Refunds, ev.RefundID, func(r *Refund) {
			r.Status = RefundStatusCompleted
			r.BankRef = ev.BankRef
		})
		// Same currency and within bounds: checked by Decide when the refund started.
		p.Refunded.Minor += ev.Amount.Minor
		if p.Refunded.Minor == p.Amount.Minor {
			p.Status = StatusRefunded
		} else {
			p.Status = StatusPartiallyRefunded
		}
	case RefundFailed:
		p.Refunds = updateRefund(p.Refunds, ev.RefundID, func(r *Refund) {
			r.Status = RefundStatusFailed
			r.FailureCode = ev.Code
		})
	case DisputeOpened:
		p.Disputes = append(slices.Clone(p.Disputes), Dispute{ID: ev.DisputeID, Amount: ev.Amount, Status: DisputeOpen})
	case AuthenticationRequired:
		p.Status = StatusRequiresAction
		p.Authentication = &Authentication{Challenge: ev.Challenge, Reason: ev.Reason}
	case AuthenticationCompleted:
		auth := *p.Authentication
		auth.Result = ev.Result
		p.Authentication = &auth
		p.Status = StatusProcessing
	case DisputeClosed:
		p.Disputes = slices.Clone(p.Disputes)
		for i := range p.Disputes {
			if p.Disputes[i].ID == ev.DisputeID {
				p.Disputes[i].Status = ev.Outcome
			}
		}
	}
	return p
}

// updateAttempt and updateRefund copy the slice so a Payment value never shares it with an older
// version.
func updateAttempt(attempts []Attempt, id uuid.UUID, change func(*Attempt)) []Attempt {
	out := slices.Clone(attempts)
	for i := range out {
		if out[i].ID == id {
			change(&out[i])
		}
	}
	return out
}

func updateRefund(refunds []Refund, id uuid.UUID, change func(*Refund)) []Refund {
	out := slices.Clone(refunds)
	for i := range out {
		if out[i].ID == id {
			change(&out[i])
		}
	}
	return out
}

func Rebuild(events []Event) Payment {
	var p Payment
	for _, e := range events {
		p = Apply(p, e)
	}
	return p
}
