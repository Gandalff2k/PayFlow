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
	KindDisputeFreeze   = "dispute_freeze"
	KindDisputeRelease  = "dispute_release"
	KindDisputeDebit    = "dispute_debit"
	KindCaptureRelease  = "capture_release"
	KindSettlement      = "settlement"
	KindPayoutReserve   = "payout_reserve"
	KindPayoutComplete  = "payout_complete"
	KindPayoutCancel    = "payout_cancel"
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
	// PaymentID is uuid.Nil for postings that belong to no payment: settlements and payouts.
	PaymentID uuid.UUID
	// ExternalRef is the id the bank's settlement file uses for the same movement: the payment id
	// of a capture, the refund_id of a refund, the bank's case id of a dispute debit.
	ExternalRef string
	Entries     []Entry
}

func BankReceivable(bank string) string        { return "bank_receivable:" + bank }
func MerchantPending(merchant string) string   { return "merchant_pending:" + merchant }
func MerchantAvailable(merchant string) string { return "merchant_available:" + merchant }
func MerchantReserved(merchant string) string  { return "merchant_reserved:" + merchant }
func PayoutsInTransit(merchant string) string  { return "payouts_in_transit:" + merchant }
func AcquirerFees(bank string) string          { return "acquirer_fees:" + bank }

const (
	PlatformFees = "platform_fees"
	PlatformCash = "platform_cash"
)

// Captured: the bank owes us the amount; we owe the merchant the amount minus the fee, pending
// until the bank settles it; the fee is platform revenue.
func Captured(id, sourceEventID uuid.UUID, e contracts.PaymentCaptured) (Posting, error) {
	net, err := e.Amount.Sub(e.Fee)
	if err != nil {
		return Posting{}, fmt.Errorf("net of fee: %w", err)
	}
	p, err := Build(id, sourceEventID, KindPaymentCaptured, e.PaymentID,
		Entry{BankReceivable(e.Bank), e.Amount},
		Entry{MerchantPending(e.MerchantID), negate(net)},
		Entry{PlatformFees, negate(e.Fee)},
	)
	p.ExternalRef = e.PaymentID.String()
	return p, err
}

// Refunded: the merchant gives back the full refunded amount (the fee is not returned) and the
// bank's receivable shrinks by the same amount.
func Refunded(id, sourceEventID uuid.UUID, e contracts.PaymentRefunded) (Posting, error) {
	p, err := Build(id, sourceEventID, KindPaymentRefunded, e.PaymentID,
		Entry{MerchantAvailable(e.MerchantID), e.Amount},
		Entry{BankReceivable(e.Bank), negate(e.Amount)},
	)
	p.ExternalRef = e.RefundID.String()
	return p, err
}

// CaptureReleaseID: one release per capture, whichever file matched it.
func CaptureReleaseID(paymentID uuid.UUID) uuid.UUID {
	return uuid.NewSHA1(paymentID, []byte("capture_release"))
}

// ReleaseCapture moves a capture's net from pending to available once the bank has settled it.
func ReleaseCapture(paymentID uuid.UUID, merchant string, net money.Amount, fileID string) (Posting, error) {
	id := CaptureReleaseID(paymentID)
	p, err := Build(id, id, KindCaptureRelease, paymentID,
		Entry{MerchantPending(merchant), net},
		Entry{MerchantAvailable(merchant), negate(net)},
	)
	p.ExternalRef = fileID
	return p, err
}

var settlementNamespace = uuid.MustParse("6f0c1d1e-4a8e-4c62-9a3f-2b7f0c8d5e41")

func SettlementID(fileID string, c money.Currency) uuid.UUID {
	return uuid.NewSHA1(settlementNamespace, []byte(fileID+"/"+c.Code()))
}

// Settlement books what the bank paid for one currency of a file: the cash came in, the bank
// kept its fee, and the bank owes us the gross less. gross = fee + net.
func Settlement(fileID, bank string, gross, fee, net money.Amount) (Posting, error) {
	id := SettlementID(fileID, gross.Currency)
	p, err := Build(id, id, KindSettlement, uuid.Nil,
		Entry{PlatformCash, net},
		Entry{AcquirerFees(bank), fee},
		Entry{BankReceivable(bank), negate(gross)},
	)
	p.ExternalRef = fileID
	return p, err
}

// Payout postings share ids derived from the payout, like a dispute's: one reserve, and one
// settlement that is either the completion or the cancellation.
func PayoutReserveID(payoutID uuid.UUID) uuid.UUID { return uuid.NewSHA1(payoutID, []byte("reserve")) }
func PayoutSettleID(payoutID uuid.UUID) uuid.UUID  { return uuid.NewSHA1(payoutID, []byte("settle")) }

// PayoutReserve takes the amount out of what the merchant can be paid while the rail moves it.
func PayoutReserve(payoutID uuid.UUID, merchant string, amount money.Amount) (Posting, error) {
	id := PayoutReserveID(payoutID)
	p, err := Build(id, id, KindPayoutReserve, uuid.Nil,
		Entry{MerchantAvailable(merchant), amount},
		Entry{PayoutsInTransit(merchant), negate(amount)},
	)
	p.ExternalRef = payoutID.String()
	return p, err
}

// PayoutComplete: the rail paid the merchant from our cash.
func PayoutComplete(payoutID uuid.UUID, merchant string, amount money.Amount) (Posting, error) {
	id := PayoutSettleID(payoutID)
	p, err := Build(id, id, KindPayoutComplete, uuid.Nil,
		Entry{PayoutsInTransit(merchant), amount},
		Entry{PlatformCash, negate(amount)},
	)
	p.ExternalRef = payoutID.String()
	return p, err
}

// PayoutCancel: the rail failed, so the amount is the merchant's to be paid again.
func PayoutCancel(payoutID uuid.UUID, merchant string, amount money.Amount) (Posting, error) {
	id := PayoutSettleID(payoutID)
	p, err := Build(id, id, KindPayoutCancel, uuid.Nil,
		Entry{PayoutsInTransit(merchant), amount},
		Entry{MerchantAvailable(merchant), negate(amount)},
	)
	p.ExternalRef = payoutID.String()
	return p, err
}

// Dispute postings have ids derived from the dispute: one freeze, and one settlement that is
// either the release or the debit. The unique primary key is what allows only one of each.
func DisputeFreezeID(disputeID uuid.UUID) uuid.UUID { return uuid.NewSHA1(disputeID, []byte("freeze")) }
func DisputeSettleID(disputeID uuid.UUID) uuid.UUID { return uuid.NewSHA1(disputeID, []byte("settle")) }

// Freeze moves the disputed amount from what the merchant can be paid to a reserve.
func Freeze(disputeID, paymentID uuid.UUID, merchant string, amount money.Amount) (Posting, error) {
	id := DisputeFreezeID(disputeID)
	return Build(id, id, KindDisputeFreeze, paymentID,
		Entry{MerchantAvailable(merchant), amount},
		Entry{MerchantReserved(merchant), negate(amount)},
	)
}

// Release gives the reserve back to the merchant: the dispute was won or withdrawn.
func Release(disputeID, paymentID uuid.UUID, merchant string, amount money.Amount) (Posting, error) {
	id := DisputeSettleID(disputeID)
	return Build(id, id, KindDisputeRelease, paymentID,
		Entry{MerchantReserved(merchant), amount},
		Entry{MerchantAvailable(merchant), negate(amount)},
	)
}

// Debit: the bank took the amount back from what it owed us, the reserve covers it, and the
// merchant pays the dispute fee to the platform.
// caseID is the bank's id for the chargeback, which its settlement file uses.
func Debit(disputeID, paymentID uuid.UUID, merchant, bank, caseID string, amount, fee money.Amount) (Posting, error) {
	id := DisputeSettleID(disputeID)
	p, err := Build(id, id, KindDisputeDebit, paymentID,
		Entry{MerchantReserved(merchant), amount},
		Entry{BankReceivable(bank), negate(amount)},
		Entry{MerchantAvailable(merchant), fee},
		Entry{PlatformFees, negate(fee)},
	)
	p.ExternalRef = caseID
	return p, err
}

// Build assembles a posting from non-zero entries and checks that it balances.
func Build(id, sourceEventID uuid.UUID, kind string, paymentID uuid.UUID, entries ...Entry) (Posting, error) {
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
