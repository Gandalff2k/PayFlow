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
	Description string
	Bank        string
	Initiator   Initiator
	// Renewals only.
	SubscriptionID *uuid.UUID
	RenewalID      *uuid.UUID
}

type Pricing struct {
	BPS        int64
	FixedMinor int64
}

type RecordApproval struct {
	BankRef string
	Pricing Pricing
}

type RecordDecline struct {
	Code string
}

type RecordTimeout struct{}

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

func (Create) commandName() string             { return "Create" }
func (RecordApproval) commandName() string     { return "RecordApproval" }
func (RecordDecline) commandName() string      { return "RecordDecline" }
func (RecordTimeout) commandName() string      { return "RecordTimeout" }
func (StartRefund) commandName() string        { return "StartRefund" }
func (RecordRefundResult) commandName() string { return "RecordRefundResult" }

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
		if err := requireAttemptStarted(p, c); err != nil {
			return nil, err
		}
		decline := Decline{Category: CategorizeDecline(c.Code), Code: c.Code, Bank: p.Attempt.Bank}
		return []Event{
			AttemptDeclined{AttemptID: p.Attempt.ID, Decline: decline},
			PaymentDeclined{Decline: decline},
		}, nil
	case RecordTimeout:
		if err := requireAttemptStarted(p, c); err != nil {
			return nil, err
		}
		return []Event{AttemptTimedOut{AttemptID: p.Attempt.ID}}, nil
	case StartRefund:
		return decideStartRefund(p, c)
	case RecordRefundResult:
		return decideRefundResult(p, c)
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
	return []Event{
		PaymentCreated{
			PaymentID:      c.PaymentID,
			MerchantID:     c.MerchantID,
			Amount:         c.Amount,
			CardToken:      c.CardToken,
			Description:    c.Description,
			Initiator:      c.Initiator,
			SubscriptionID: c.SubscriptionID,
			RenewalID:      c.RenewalID,
		},
		AttemptStarted{AttemptID: c.AttemptID, Bank: c.Bank},
	}, nil
}

func decideApproval(p Payment, c RecordApproval) ([]Event, error) {
	if err := requireAttemptStarted(p, c); err != nil {
		return nil, err
	}
	fee, err := money.Fee(p.Amount, c.Pricing.BPS, c.Pricing.FixedMinor)
	if err != nil {
		return nil, fmt.Errorf("fee: %w", err)
	}
	return []Event{
		AttemptApproved{AttemptID: p.Attempt.ID, BankRef: c.BankRef},
		PaymentCaptured{Amount: p.Amount, Fee: fee},
	}, nil
}

func decideStartRefund(p Payment, c StartRefund) ([]Event, error) {
	if p.Status != StatusCaptured && p.Status != StatusPartiallyRefunded {
		return nil, fmt.Errorf("%w: status %s", ErrNotRefundable, p.Status)
	}
	if pending, ok := p.PendingRefund(); ok {
		return nil, fmt.Errorf("%w: %s", ErrRefundInProgress, pending.ID)
	}
	remaining, err := p.Refundable()
	if err != nil {
		return nil, err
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

func requireAttemptStarted(p Payment, cmd Command) error {
	if p.Attempt.Status != AttemptStatusStarted {
		return fmt.Errorf("%w: %s with attempt %s", ErrInvalidTransition, cmd.commandName(), p.Attempt.Status)
	}
	return nil
}

func CategorizeDecline(code string) DeclineCategory {
	switch code {
	case "insufficient_funds", "do_not_honor":
		return DeclineSoft
	default:
		return DeclineHard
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
		p.Description = ev.Description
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
	case AttemptStarted:
		p.Attempt = Attempt{ID: ev.AttemptID, Bank: ev.Bank, Status: AttemptStatusStarted}
	case AttemptApproved:
		p.Attempt.Status = AttemptStatusApproved
		p.Attempt.BankRef = ev.BankRef
	case AttemptDeclined:
		p.Attempt.Status = AttemptStatusDeclined
		decline := ev.Decline
		p.Attempt.Decline = &decline
	case AttemptTimedOut:
		p.Attempt.Status = AttemptStatusTimedOut
	case PaymentCaptured:
		p.Status = StatusCaptured
		p.Fee = ev.Fee
	case PaymentDeclined:
		p.Status = StatusDeclined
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
	}
	return p
}

// updateRefund copies the slice so a Payment value never shares refunds with an older version.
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
