// Package disputes runs the ledger side of a dispute: commands from the disputes saga that
// freeze the disputed amount and later release or debit it.
package disputes

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Gandalff2k/PayFlow/internal/ledger/posting"
	"github.com/Gandalff2k/PayFlow/internal/ledger/store"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

var (
	ErrNotFrozen      = errors.New("dispute funds are not frozen")
	ErrAlreadySettled = errors.New("dispute funds are already settled the other way")
	ErrFreezeMismatch = errors.New("dispute already frozen with other terms")
	ErrInvalid        = errors.New("invalid dispute command")
)

type Result string

const (
	Applied Result = "applied"
	Repeat  Result = "repeat"
)

type Commands struct {
	Pool *pgxpool.Pool
}

func (c Commands) Freeze(ctx context.Context, disputeID, paymentID uuid.UUID, merchant string, amount money.Amount) (Result, error) {
	if merchant == "" || paymentID == uuid.Nil || !amount.IsPositive() {
		return "", fmt.Errorf("%w: payment_id, merchant_id and a positive amount are required", ErrInvalid)
	}
	want, err := posting.Freeze(disputeID, paymentID, merchant, amount)
	if err != nil {
		return "", err
	}
	return c.apply(ctx, disputeID, func(tx pgx.Tx) (Result, error) {
		have, found, err := store.Load(ctx, tx, want.ID)
		if err != nil {
			return "", err
		}
		if !found {
			return Applied, store.Insert(ctx, tx, want)
		}
		if have.PaymentID != paymentID || !sameEntries(have, want) {
			return "", ErrFreezeMismatch
		}
		return Repeat, nil
	})
}

func (c Commands) Release(ctx context.Context, disputeID uuid.UUID) (Result, error) {
	return c.settle(ctx, disputeID, posting.KindDisputeRelease, func(f frozen) (posting.Posting, error) {
		return posting.Release(disputeID, f.paymentID, f.merchant, f.amount)
	})
}

// caseID may be empty for a debit booked before case ids were recorded: settlement then matches it with nothing.
func (c Commands) Debit(ctx context.Context, disputeID uuid.UUID, bank, caseID string, fee money.Amount) (Result, error) {
	if bank == "" || fee.Minor < 0 {
		return "", fmt.Errorf("%w: bank and a non-negative fee are required", ErrInvalid)
	}
	return c.settle(ctx, disputeID, posting.KindDisputeDebit, func(f frozen) (posting.Posting, error) {
		if fee.Currency != f.amount.Currency {
			return posting.Posting{}, fmt.Errorf("%w: fee in %s, dispute in %s", ErrInvalid, fee.Currency, f.amount.Currency)
		}
		return posting.Debit(disputeID, f.paymentID, f.merchant, bank, caseID, f.amount, fee)
	})
}

type frozen struct {
	paymentID uuid.UUID
	merchant  string
	amount    money.Amount
}

// settle writes the one settlement posting. Its amount comes from the freeze, never from the
// caller, so the reserve always returns to zero.
func (c Commands) settle(ctx context.Context, disputeID uuid.UUID, kind string, build func(frozen) (posting.Posting, error)) (Result, error) {
	return c.apply(ctx, disputeID, func(tx pgx.Tx) (Result, error) {
		freeze, found, err := store.Load(ctx, tx, posting.DisputeFreezeID(disputeID))
		if err != nil {
			return "", err
		}
		if !found {
			return "", ErrNotFrozen
		}
		settled, found, err := store.Load(ctx, tx, posting.DisputeSettleID(disputeID))
		if err != nil {
			return "", err
		}
		if found {
			if settled.Kind != kind {
				return "", fmt.Errorf("%w: %s", ErrAlreadySettled, settled.Kind)
			}
			return Repeat, nil
		}
		f, err := frozenFrom(freeze)
		if err != nil {
			return "", err
		}
		p, err := build(f)
		if err != nil {
			return "", err
		}
		return Applied, store.Insert(ctx, tx, p)
	})
}

// apply serializes commands of one dispute with a transaction-scoped advisory lock, so two
// concurrent commands cannot both find "nothing settled yet".
func (c Commands) apply(ctx context.Context, disputeID uuid.UUID, fn func(tx pgx.Tx) (Result, error)) (Result, error) {
	var result Result
	err := db.InTx(ctx, c.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, disputeID.String()); err != nil {
			return fmt.Errorf("lock dispute %s: %w", disputeID, err)
		}
		var err error
		result, err = fn(tx)
		return err
	})
	if err != nil {
		return "", err
	}
	return result, nil
}

func frozenFrom(p posting.Posting) (frozen, error) {
	for _, e := range p.Entries {
		if merchant, ok := strings.CutPrefix(e.Account, posting.MerchantReserved("")); ok {
			return frozen{paymentID: p.PaymentID, merchant: merchant, amount: money.New(-e.Amount.Minor, e.Amount.Currency)}, nil
		}
	}
	return frozen{}, fmt.Errorf("freeze posting %s has no reserve entry", p.ID)
}

func sameEntries(a, b posting.Posting) bool {
	if len(a.Entries) != len(b.Entries) {
		return false
	}
	for i := range a.Entries {
		if a.Entries[i] != b.Entries[i] {
			return false
		}
	}
	return true
}
