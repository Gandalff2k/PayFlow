package posting

import (
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const (
	KindPaymentCaptured = "payment_captured"
	KindPaymentRefunded = "payment_refunded"
)

var ErrUnbalanced = errors.New("posting does not balance")

// Entry amounts are signed: debit positive, credit negative.
type Entry struct {
	Account string
	Amount  money.Amount
}

type Posting struct {
	ID            uuid.UUID
	SourceEventID uuid.UUID
	Kind          string
	PaymentID     uuid.UUID
	Entries       []Entry
}

func BankReceivable(bank string) string        { return "bank_receivable:" + bank }
func MerchantAvailable(merchant string) string { return "merchant_available:" + merchant }

const PlatformFees = "platform_fees"

// Captured: the bank owes us the amount; we owe the merchant the amount minus the fee; the fee
// is platform revenue.
func Captured(id, sourceEventID uuid.UUID, e contracts.PaymentCaptured) (Posting, error) {
	net, err := e.Amount.Sub(e.Fee)
	if err != nil {
		return Posting{}, fmt.Errorf("net of fee: %w", err)
	}
	return build(id, sourceEventID, KindPaymentCaptured, e.PaymentID,
		Entry{BankReceivable(e.Bank), e.Amount},
		Entry{MerchantAvailable(e.MerchantID), negate(net)},
		Entry{PlatformFees, negate(e.Fee)},
	)
}

// Refunded: the merchant gives back the full refunded amount (the fee is not returned) and the
// bank's receivable shrinks by the same amount.
func Refunded(id, sourceEventID uuid.UUID, e contracts.PaymentRefunded) (Posting, error) {
	return build(id, sourceEventID, KindPaymentRefunded, e.PaymentID,
		Entry{MerchantAvailable(e.MerchantID), e.Amount},
		Entry{BankReceivable(e.Bank), negate(e.Amount)},
	)
}

func build(id, sourceEventID uuid.UUID, kind string, paymentID uuid.UUID, entries ...Entry) (Posting, error) {
	p := Posting{ID: id, SourceEventID: sourceEventID, Kind: kind, PaymentID: paymentID}
	for _, e := range entries {
		if e.Amount.Minor != 0 {
			p.Entries = append(p.Entries, e)
		}
	}
	if err := p.Validate(); err != nil {
		return Posting{}, err
	}
	return p, nil
}

func (p Posting) Validate() error {
	if len(p.Entries) < 2 {
		return fmt.Errorf("%w: %d entries", ErrUnbalanced, len(p.Entries))
	}
	sums := map[money.Currency]money.Amount{}
	for _, e := range p.Entries {
		sum, ok := sums[e.Amount.Currency]
		if !ok {
			sum = money.Zero(e.Amount.Currency)
		}
		next, err := sum.Add(e.Amount)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrUnbalanced, err)
		}
		sums[e.Amount.Currency] = next
	}
	for cur, sum := range sums {
		if sum.Minor != 0 {
			return fmt.Errorf("%w: %s sums to %d", ErrUnbalanced, cur, sum.Minor)
		}
	}
	return nil
}

func negate(a money.Amount) money.Amount { return money.New(-a.Minor, a.Currency) }
