package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/ledger/posting"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func Insert(ctx context.Context, tx pgx.Tx, p posting.Posting) error {
	inserted, err := insert(ctx, tx, p, "")
	if err == nil && !inserted {
		err = fmt.Errorf("insert posting %s: already exists", p.ID)
	}
	return err
}

// InsertIfAbsent writes the posting unless one with its id exists. A concurrent writer of the
// same id waits on the primary key and then finds it, so a deterministic id is applied once.
func InsertIfAbsent(ctx context.Context, tx pgx.Tx, p posting.Posting) (bool, error) {
	return insert(ctx, tx, p, "ON CONFLICT (id) DO NOTHING")
}

func insert(ctx context.Context, tx pgx.Tx, p posting.Posting, onConflict string) (bool, error) {
	if err := p.Validate(); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO postings (id, source_event_id, kind, payment_id, external_ref) VALUES ($1, $2, $3, $4, $5) `+onConflict,
		p.ID, p.SourceEventID, p.Kind, nullUUID(p.PaymentID), nullString(p.ExternalRef))
	if err != nil {
		return false, fmt.Errorf("insert posting %s: %w", p.ID, err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	batch := &pgx.Batch{}
	for _, e := range p.Entries {
		batch.Queue(`INSERT INTO entries (posting_id, account, currency, amount_minor) VALUES ($1, $2, $3, $4)`,
			p.ID, e.Account, e.Amount.Currency.Code(), e.Amount.Minor)
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return false, fmt.Errorf("insert entries %s: %w", p.ID, err)
	}
	return true, nil
}

func nullUUID(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

func nullString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

type Balance struct {
	Currency       string `json:"currency"`
	PendingMinor   int64  `json:"pending_minor"`
	AvailableMinor int64  `json:"available_minor"`
	ReservedMinor  int64  `json:"reserved_minor"`
	InTransitMinor int64  `json:"in_transit_minor"`
}

// MerchantBalances shows what the platform owes the merchant: the accounts are liabilities, so
// their credits (negative) are shown as positive balances. Pending waits for the bank to settle,
// reserved is held for open disputes, in transit is on its way to the merchant.
func MerchantBalances(ctx context.Context, q db.Querier, merchantID string) ([]Balance, error) {
	rows, err := q.Query(ctx, `
		SELECT currency,
		       -coalesce(sum(amount_minor) FILTER (WHERE account = $1), 0)::bigint,
		       -coalesce(sum(amount_minor) FILTER (WHERE account = $2), 0)::bigint,
		       -coalesce(sum(amount_minor) FILTER (WHERE account = $3), 0)::bigint,
		       -coalesce(sum(amount_minor) FILTER (WHERE account = $4), 0)::bigint
		FROM entries WHERE account IN ($1, $2, $3, $4)
		GROUP BY currency ORDER BY currency`,
		posting.MerchantPending(merchantID), posting.MerchantAvailable(merchantID),
		posting.MerchantReserved(merchantID), posting.PayoutsInTransit(merchantID))
	if err != nil {
		return nil, fmt.Errorf("balances: %w", err)
	}
	defer rows.Close()
	out := []Balance{}
	for rows.Next() {
		var b Balance
		if err := rows.Scan(&b.Currency, &b.PendingMinor, &b.AvailableMinor, &b.ReservedMinor, &b.InTransitMinor); err != nil {
			return nil, fmt.Errorf("scan balance: %w", err)
		}
		if _, err := money.ParseCurrency(b.Currency); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("balances: %w", err)
	}
	return out, nil
}

type Payable struct {
	MerchantID     string `json:"merchant_id"`
	Currency       string `json:"currency"`
	AvailableMinor int64  `json:"available_minor"`
}

// AvailableAbove lists every merchant and currency whose available balance is above the floor.
func AvailableAbove(ctx context.Context, q db.Querier, floor int64) ([]Payable, error) {
	rows, err := q.Query(ctx, `
		SELECT substr(account, length($1) + 1), currency, -sum(amount_minor)::bigint
		FROM entries WHERE account LIKE $1 || '%'
		GROUP BY account, currency HAVING -sum(amount_minor) > $2
		ORDER BY 1, 2`, posting.MerchantAvailable(""), floor)
	if err != nil {
		return nil, fmt.Errorf("available above: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Payable])
}

// MerchantAvailable is one merchant's available balance in one currency.
func MerchantAvailable(ctx context.Context, q db.Querier, merchantID string, c money.Currency) (money.Amount, error) {
	var minor int64
	err := q.QueryRow(ctx, `SELECT -coalesce(sum(amount_minor), 0)::bigint FROM entries WHERE account = $1 AND currency = $2`,
		posting.MerchantAvailable(merchantID), c.Code()).Scan(&minor)
	if err != nil {
		return money.Amount{}, fmt.Errorf("available %s: %w", merchantID, err)
	}
	return money.New(minor, c), nil
}

type ReceivableItem struct {
	Seq         int64      `json:"seq"`
	Kind        string     `json:"kind"`
	ExternalRef string     `json:"external_ref"`
	PaymentID   *uuid.UUID `json:"payment_id,omitempty"`
	Currency    string     `json:"currency"`
	AmountMinor int64      `json:"amount_minor"`
	CreatedAt   time.Time  `json:"created_at"`
}

// FeedCursor is (xid, seq) of the last item read; see migration 00002 for why both.
type FeedCursor struct {
	XID uint64
	Seq int64
}

func (c FeedCursor) String() string { return fmt.Sprintf("%d:%d", c.XID, c.Seq) }

func ParseFeedCursor(s string) (FeedCursor, error) {
	if s == "" {
		return FeedCursor{}, nil
	}
	var c FeedCursor
	if _, err := fmt.Sscanf(s, "%d:%d", &c.XID, &c.Seq); err != nil {
		return FeedCursor{}, fmt.Errorf("feed cursor %q: %w", s, err)
	}
	return c, nil
}

// ReceivableItems are the postings that changed what the bank owes us, other than its own
// settlements, in commit-safe order after the cursor. It stops below the oldest transaction still
// running, so an item that commits late is read on a later call instead of being passed over.
func ReceivableItems(ctx context.Context, q db.Querier, bank string, after FeedCursor, limit int) ([]ReceivableItem, FeedCursor, error) {
	rows, err := q.Query(ctx, `
		SELECT p.xid::text, p.seq, p.kind, coalesce(p.external_ref, ''), p.payment_id, e.currency, e.amount_minor, p.created_at
		FROM postings p JOIN entries e ON e.posting_id = p.id
		WHERE e.account = $1 AND p.kind <> $2
		  AND (p.xid, p.seq) > ($3::text::xid8, $4)
		  AND p.xid < pg_snapshot_xmin(pg_current_snapshot())
		ORDER BY p.xid, p.seq
		LIMIT $5`, posting.BankReceivable(bank), posting.KindSettlement, strconv.FormatUint(after.XID, 10), after.Seq, limit)
	if err != nil {
		return nil, after, fmt.Errorf("receivable items: %w", err)
	}
	defer rows.Close()
	out := []ReceivableItem{}
	next := after
	for rows.Next() {
		var (
			it  ReceivableItem
			xid uint64
		)
		var xidText string
		if err = rows.Scan(&xidText, &it.Seq, &it.Kind, &it.ExternalRef, &it.PaymentID, &it.Currency, &it.AmountMinor, &it.CreatedAt); err != nil {
			return nil, after, fmt.Errorf("scan receivable item: %w", err)
		}
		if xid, err = strconv.ParseUint(xidText, 10, 64); err != nil {
			return nil, after, fmt.Errorf("receivable item xid %q: %w", xidText, err)
		}
		out = append(out, it)
		next = FeedCursor{XID: xid, Seq: it.Seq}
	}
	if err := rows.Err(); err != nil {
		return nil, after, fmt.Errorf("receivable items: %w", err)
	}
	return out, next, nil
}

// CaptureOf finds the capture posting of a payment.
func CaptureOf(ctx context.Context, q db.Querier, paymentID uuid.UUID) (posting.Posting, bool, error) {
	var id uuid.UUID
	err := q.QueryRow(ctx, `SELECT id FROM postings WHERE payment_id = $1 AND kind = $2`, paymentID, posting.KindPaymentCaptured).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return posting.Posting{}, false, nil
	}
	if err != nil {
		return posting.Posting{}, false, fmt.Errorf("capture of %s: %w", paymentID, err)
	}
	return Load(ctx, q, id)
}

func Load(ctx context.Context, q db.Querier, id uuid.UUID) (posting.Posting, bool, error) {
	p := posting.Posting{ID: id}
	var (
		paymentID   *uuid.UUID
		externalRef *string
	)
	err := q.QueryRow(ctx, `SELECT source_event_id, kind, payment_id, external_ref FROM postings WHERE id = $1`, id).
		Scan(&p.SourceEventID, &p.Kind, &paymentID, &externalRef)
	if errors.Is(err, pgx.ErrNoRows) {
		return posting.Posting{}, false, nil
	}
	if err != nil {
		return posting.Posting{}, false, fmt.Errorf("load posting %s: %w", id, err)
	}
	if paymentID != nil {
		p.PaymentID = *paymentID
	}
	if externalRef != nil {
		p.ExternalRef = *externalRef
	}
	rows, err := q.Query(ctx, `SELECT account, currency, amount_minor FROM entries WHERE posting_id = $1 ORDER BY id`, id)
	if err != nil {
		return posting.Posting{}, false, fmt.Errorf("load entries %s: %w", id, err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			account, code string
			minor         int64
		)
		if err := rows.Scan(&account, &code, &minor); err != nil {
			return posting.Posting{}, false, fmt.Errorf("scan entry: %w", err)
		}
		cur, err := money.ParseCurrency(code)
		if err != nil {
			return posting.Posting{}, false, err
		}
		p.Entries = append(p.Entries, posting.Entry{Account: account, Amount: money.New(minor, cur)})
	}
	if err := rows.Err(); err != nil {
		return posting.Posting{}, false, fmt.Errorf("load entries %s: %w", id, err)
	}
	return p, true, nil
}
