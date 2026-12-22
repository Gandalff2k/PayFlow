package posting

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"pgregory.net/rapid"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func balance(postings []Posting, account string) int64 {
	var sum int64
	for _, p := range postings {
		for _, e := range p.Entries {
			if e.Account == account {
				sum += e.Amount.Minor
			}
		}
	}
	return sum
}

func TestCaptureThenFullRefundLeavesMerchantOwingTheFee(t *testing.T) {
	pay := uuid.New()
	captured, err := Captured(uuid.New(), uuid.New(), contracts.PaymentCaptured{
		PaymentID: pay, MerchantID: "m", Amount: money.New(1099, money.USD), Fee: money.New(62, money.USD), Bank: "bank_a",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := -balance([]Posting{captured}, MerchantPending("m")); got != 1037 {
		t.Fatalf("merchant pending after capture %d, want 1037", got)
	}
	refunded, err := Refunded(uuid.New(), uuid.New(), contracts.PaymentRefunded{
		PaymentID: pay, MerchantID: "m", Amount: money.New(1099, money.USD), Bank: "bank_a",
	})
	if err != nil {
		t.Fatal(err)
	}
	all := []Posting{captured, refunded}
	if got := -balance(all, MerchantPending("m")) - balance(all, MerchantAvailable("m")); got != -62 {
		t.Fatalf("merchant pending + available after full refund %d, want -62", got)
	}
	if got := balance(all, BankReceivable("bank_a")); got != 0 {
		t.Fatalf("bank receivable %d, want 0", got)
	}
	if got := -balance(all, PlatformFees); got != 62 {
		t.Fatalf("platform fees %d, want 62", got)
	}
}

func TestEveryPostingBalances(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cur := rapid.SampledFrom([]money.Currency{money.USD, money.JPY, money.KWD}).Draw(t, "currency")
		amount := rapid.Int64Range(1, 1<<40).Draw(t, "amount")
		fee := rapid.Int64Range(0, amount+100).Draw(t, "fee") // a fee above the amount is allowed
		p, err := Captured(uuid.New(), uuid.New(), contracts.PaymentCaptured{
			PaymentID: uuid.New(), MerchantID: "m", Amount: money.New(amount, cur), Fee: money.New(fee, cur), Bank: "b",
		})
		if err != nil {
			t.Fatal(err)
		}
		if err = p.Validate(); err != nil {
			t.Fatal(err)
		}
		r, err := Refunded(uuid.New(), uuid.New(), contracts.PaymentRefunded{
			PaymentID: uuid.New(), MerchantID: "m", Amount: money.New(rapid.Int64Range(1, amount).Draw(t, "refund"), cur), Bank: "b",
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Validate(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestValidateRejectsUnbalanced(t *testing.T) {
	p := Posting{Entries: []Entry{{"a", money.New(10, money.USD)}, {"b", money.New(-9, money.USD)}}}
	if err := p.Validate(); !errors.Is(err, ErrUnbalanced) {
		t.Fatalf("got %v", err)
	}
	mixed := Posting{Entries: []Entry{{"a", money.New(10, money.USD)}, {"b", money.New(-10, money.EUR)}}}
	if err := mixed.Validate(); !errors.Is(err, ErrUnbalanced) {
		t.Fatalf("mixed currencies: %v", err)
	}
}

func TestDisputePostingsBalanceAndEmptyTheReserve(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cur := rapid.SampledFrom([]money.Currency{money.USD, money.JPY, money.KWD}).Draw(t, "currency")
		amount := money.New(rapid.Int64Range(1, 1<<40).Draw(t, "amount"), cur)
		fee := money.New(rapid.Int64Range(0, 1<<20).Draw(t, "fee"), cur)
		dispute, pay := uuid.New(), uuid.New()
		freeze, err := Freeze(dispute, pay, "m", amount)
		if err != nil {
			t.Fatal(err)
		}
		release, err := Release(dispute, pay, "m", amount)
		if err != nil {
			t.Fatal(err)
		}
		debit, err := Debit(dispute, pay, "m", "bank_a", "cb_1", amount, fee)
		if err != nil {
			t.Fatal(err)
		}
		if release.ID != debit.ID || release.ID == freeze.ID {
			t.Fatalf("release and debit must share the settlement id, distinct from the freeze")
		}
		for _, settled := range []Posting{release, debit} {
			if got := balance([]Posting{freeze, settled}, MerchantReserved("m")); got != 0 {
				t.Fatalf("%s leaves reserve %d", settled.Kind, got)
			}
		}
		if got := -balance([]Posting{freeze, debit}, MerchantAvailable("m")); got != -amount.Minor-fee.Minor {
			t.Fatalf("available after debit %d, want %d", got, -amount.Minor-fee.Minor)
		}
	})
}

func TestSettlementAndPayoutPostings(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cur := rapid.SampledFrom(money.Currencies()).Draw(t, "currency")
		amount := rapid.Int64Range(1, 1<<40).Draw(t, "amount")
		fee := rapid.Int64Range(0, amount).Draw(t, "fee")
		pay := uuid.New()
		captured, err := Captured(uuid.New(), uuid.New(), contracts.PaymentCaptured{
			PaymentID: pay, MerchantID: "m", Amount: money.New(amount, cur), Fee: money.New(fee, cur), Bank: "b",
		})
		if err != nil {
			t.Fatal(err)
		}
		net := money.New(amount-fee, cur)
		var all []Posting
		all = append(all, captured)
		if net.Minor > 0 {
			release, relErr := ReleaseCapture(pay, "m", net, "file-1")
			if relErr != nil {
				t.Fatal(relErr)
			}
			all = append(all, release)
		}
		if got := balance(all, MerchantPending("m")); got != 0 {
			t.Fatalf("pending after release %d", got)
		}
		if got := -balance(all, MerchantAvailable("m")); got != net.Minor {
			t.Fatalf("available after release %d, want %d", got, net.Minor)
		}
		receivable := balance(all, BankReceivable("b"))

		acq := rapid.Int64Range(0, amount).Draw(t, "acquirer fee")
		settled, err := Settlement("file-1", "b", money.New(amount, cur), money.New(acq, cur), money.New(amount-acq, cur))
		if err != nil {
			t.Fatal(err)
		}
		if got := balance([]Posting{settled}, BankReceivable("b")); got != -amount {
			t.Fatalf("settlement takes %d off the receivable, want %d", got, -amount)
		}
		if net.Minor > 0 {
			payout := uuid.New()
			reserve, err := PayoutReserve(payout, "m", net)
			if err != nil {
				t.Fatal(err)
			}
			for _, end := range []func(uuid.UUID, string, money.Amount) (Posting, error){PayoutComplete, PayoutCancel} {
				settle, err := end(payout, "m", net)
				if err != nil {
					t.Fatal(err)
				}
				if settle.ID != PayoutSettleID(payout) {
					t.Fatalf("%s must use the shared settle id", settle.Kind)
				}
				both := []Posting{reserve, settle}
				if got := balance(both, PayoutsInTransit("m")); got != 0 {
					t.Fatalf("%s leaves in transit %d", settle.Kind, got)
				}
				if got := balance(both, BankReceivable("b")); got != 0 {
					t.Fatalf("payouts must not touch the receivable")
				}
			}
		}
		if got := balance(all[1:], BankReceivable("b")); got != 0 || receivable != amount {
			t.Fatalf("a release must not touch the receivable: %d", got)
		}
	})
}
