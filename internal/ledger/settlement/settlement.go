// Package settlement runs the ledger side of settlement and payouts: commands from the settlement
// service that book a bank's file, release settled captures and move payouts.
package settlement

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
	ErrInvalid            = errors.New("invalid settlement command")
	ErrSettlementMismatch = errors.New("file already booked with other totals")
	ErrNothingToPay       = errors.New("nothing to pay")
	ErrNotReserved        = errors.New("payout is not reserved")
	ErrAlreadySettled     = errors.New("payout already settled the other way")
	ErrReserveMismatch    = errors.New("payout already reserved for another merchant or currency")
)

type Result string

const (
	Applied Result = "applied"
	Repeat  Result = "repeat"
)

const MaxReleaseBatch = 500

type Commands struct {
	Pool *pgxpool.Pool
}

type Total struct {
	Currency money.Currency `json:"currency"`
	Gross    int64          `json:"gross"`
	Fee      int64          `json:"fee"`
	Net      int64          `json:"net"`
}

// Settle books a file's totals, one posting per currency. A file is booked once: a repeat with
// the same totals is a no-op, other totals are a conflict.
func (c Commands) Settle(ctx context.Context, fileID, bank string, totals []Total) (Result, error) {
	if fileID == "" || bank == "" || len(totals) == 0 {
		return "", fmt.Errorf("%w: file id, bank and totals are required", ErrInvalid)
	}
	var want []posting.Posting
	seen := map[money.Currency]bool{}
	for _, t := range totals {
		if t.Currency.IsZero() || seen[t.Currency] || t.Gross != t.Fee+t.Net {
			return "", fmt.Errorf("%w: each currency once, with gross = fee + net", ErrInvalid)
		}
		seen[t.Currency] = true
		if t.Gross == 0 && t.Fee == 0 {
			continue
		}
		p, err := posting.Settlement(fileID, bank,
			money.New(t.Gross, t.Currency), money.New(t.Fee, t.Currency), money.New(t.Net, t.Currency))
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrInvalid, err)
		}
		want = append(want, p)
	}
	var result Result
	err := db.InTx(ctx, c.Pool, func(tx pgx.Tx) error {
		if err := lock(ctx, tx, "settlement:"+fileID); err != nil {
			return err
		}
		var booked int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM postings WHERE kind = $1 AND external_ref = $2`,
			posting.KindSettlement, fileID).Scan(&booked); err != nil {
			return fmt.Errorf("booked postings of %s: %w", fileID, err)
		}
		if booked == 0 {
			result = Applied
			for _, p := range want {
				if err := store.Insert(ctx, tx, p); err != nil {
					return err
				}
			}
			return nil
		}
		if booked != len(want) {
			return ErrSettlementMismatch
		}
		for _, p := range want {
			have, found, err := store.Load(ctx, tx, p.ID)
			if err != nil {
				return err
			}
			if !found || !slices.Equal(have.Entries, p.Entries) {
				return ErrSettlementMismatch
			}
		}
		result = Repeat
		return nil
	})
	return result, err
}

type Released struct {
	Released []uuid.UUID `json:"released"`
	Already  []uuid.UUID `json:"already"`
	Unknown  []uuid.UUID `json:"unknown"`
	// NotPending captures were booked before settlement files existed, straight to available: nothing to release.
	NotPending []uuid.UUID `json:"not_pending"`
}

// Release moves each payment's capture net from pending to available, once per capture.
func (c Commands) Release(ctx context.Context, fileID string, paymentIDs []uuid.UUID) (Released, error) {
	if fileID == "" || len(paymentIDs) == 0 || len(paymentIDs) > MaxReleaseBatch {
		return Released{}, fmt.Errorf("%w: file id and 1 to %d payment ids are required", ErrInvalid, MaxReleaseBatch)
	}
	// Sorted, so two overlapping batches take the posting keys in the same order.
	ids := slices.Clone(paymentIDs)
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return strings.Compare(a.String(), b.String()) })
	ids = slices.Compact(ids)

	var out Released
	err := db.InTx(ctx, c.Pool, func(tx pgx.Tx) error {
		out = Released{Released: []uuid.UUID{}, Already: []uuid.UUID{}, Unknown: []uuid.UUID{}, NotPending: []uuid.UUID{}}
		for _, id := range ids {
			capture, found, err := store.CaptureOf(ctx, tx, id)
			if err != nil {
				return err
			}
			if !found {
				out.Unknown = append(out.Unknown, id)
				continue
			}
			merchant, net, ok := pendingOf(capture)
			if !ok {
				out.NotPending = append(out.NotPending, id)
				continue
			}
			p, err := posting.ReleaseCapture(id, merchant, net, fileID)
			if err != nil {
				return err
			}
			inserted, err := store.InsertIfAbsent(ctx, tx, p)
			if err != nil {
				return err
			}
			if inserted {
				out.Released = append(out.Released, id)
			} else {
				out.Already = append(out.Already, id)
			}
		}
		return nil
	})
	return out, err
}

func pendingOf(capture posting.Posting) (string, money.Amount, bool) {
	for _, e := range capture.Entries {
		if merchant, ok := strings.CutPrefix(e.Account, posting.MerchantPending("")); ok {
			return merchant, money.New(-e.Amount.Minor, e.Amount.Currency), true
		}
	}
	return "", money.Amount{}, false
}

// Reserve takes the merchant's whole available balance for the payout and returns it. The
// amount is decided here, under the merchant's lock, so two payouts never take the same money.
func (c Commands) Reserve(ctx context.Context, payoutID uuid.UUID, merchant string, cur money.Currency) (money.Amount, Result, error) {
	if payoutID == uuid.Nil || merchant == "" || cur.IsZero() {
		return money.Amount{}, "", fmt.Errorf("%w: payout id, merchant_id and currency are required", ErrInvalid)
	}
	var (
		amount money.Amount
		result Result
	)
	err := db.InTx(ctx, c.Pool, func(tx pgx.Tx) error {
		if err := lock(ctx, tx, "payout:"+merchant+":"+cur.Code()); err != nil {
			return err
		}
		have, found, err := store.Load(ctx, tx, posting.PayoutReserveID(payoutID))
		if err != nil {
			return err
		}
		if found {
			m, a, ok := inTransitOf(have)
			if !ok || m != merchant || a.Currency != cur {
				return ErrReserveMismatch
			}
			amount, result = a, Repeat
			return nil
		}
		available, err := store.MerchantAvailable(ctx, tx, merchant, cur)
		if err != nil {
			return err
		}
		if !available.IsPositive() {
			return ErrNothingToPay
		}
		p, err := posting.PayoutReserve(payoutID, merchant, available)
		if err != nil {
			return err
		}
		amount, result = available, Applied
		return store.Insert(ctx, tx, p)
	})
	return amount, result, err
}

func (c Commands) Complete(ctx context.Context, payoutID uuid.UUID) (Result, error) {
	return c.settle(ctx, payoutID, posting.KindPayoutComplete, posting.PayoutComplete)
}

func (c Commands) Cancel(ctx context.Context, payoutID uuid.UUID) (Result, error) {
	return c.settle(ctx, payoutID, posting.KindPayoutCancel, posting.PayoutCancel)
}

// settle writes the payout's one settlement posting, with the amount of its reserve.
func (c Commands) settle(ctx context.Context, payoutID uuid.UUID, kind string,
	build func(uuid.UUID, string, money.Amount) (posting.Posting, error),
) (Result, error) {
	var result Result
	err := db.InTx(ctx, c.Pool, func(tx pgx.Tx) error {
		if err := lock(ctx, tx, "payout:"+payoutID.String()); err != nil {
			return err
		}
		reserve, found, err := store.Load(ctx, tx, posting.PayoutReserveID(payoutID))
		if err != nil {
			return err
		}
		if !found {
			return ErrNotReserved
		}
		settled, found, err := store.Load(ctx, tx, posting.PayoutSettleID(payoutID))
		if err != nil {
			return err
		}
		if found {
			if settled.Kind != kind {
				return fmt.Errorf("%w: %s", ErrAlreadySettled, settled.Kind)
			}
			result = Repeat
			return nil
		}
		merchant, amount, ok := inTransitOf(reserve)
		if !ok {
			return fmt.Errorf("reserve posting %s has no in-transit entry", reserve.ID)
		}
		p, err := build(payoutID, merchant, amount)
		if err != nil {
			return err
		}
		result = Applied
		return store.Insert(ctx, tx, p)
	})
	return result, err
}

func inTransitOf(reserve posting.Posting) (string, money.Amount, bool) {
	for _, e := range reserve.Entries {
		if merchant, ok := strings.CutPrefix(e.Account, posting.PayoutsInTransit("")); ok {
			return merchant, money.New(-e.Amount.Minor, e.Amount.Currency), true
		}
	}
	return "", money.Amount{}, false
}

func lock(ctx context.Context, tx pgx.Tx, key string) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, key); err != nil {
		return fmt.Errorf("lock %s: %w", key, err)
	}
	return nil
}
