package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/ledger/posting"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func Insert(ctx context.Context, tx pgx.Tx, p posting.Posting) error {
	if err := p.Validate(); err != nil {
		return err
	}
	batch := &pgx.Batch{}
	batch.Queue(`INSERT INTO postings (id, source_event_id, kind, payment_id) VALUES ($1, $2, $3, $4)`,
		p.ID, p.SourceEventID, p.Kind, p.PaymentID)
	for _, e := range p.Entries {
		batch.Queue(`INSERT INTO entries (posting_id, account, currency, amount_minor) VALUES ($1, $2, $3, $4)`,
			p.ID, e.Account, e.Amount.Currency.Code(), e.Amount.Minor)
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("insert posting %s: %w", p.ID, err)
	}
	return nil
}

type Balance struct {
	Currency       string `json:"currency"`
	AvailableMinor int64  `json:"available_minor"`
	ReservedMinor  int64  `json:"reserved_minor"`
}

// MerchantBalances shows what the platform owes the merchant: the accounts are liabilities, so
// their credits (negative) are shown as positive balances. Reserved is held for open disputes.
func MerchantBalances(ctx context.Context, q db.Querier, merchantID string) ([]Balance, error) {
	rows, err := q.Query(ctx, `
		SELECT currency,
		       -coalesce(sum(amount_minor) FILTER (WHERE account = $1), 0)::bigint,
		       -coalesce(sum(amount_minor) FILTER (WHERE account = $2), 0)::bigint
		FROM entries WHERE account IN ($1, $2)
		GROUP BY currency ORDER BY currency`, posting.MerchantAvailable(merchantID), posting.MerchantReserved(merchantID))
	if err != nil {
		return nil, fmt.Errorf("balances: %w", err)
	}
	defer rows.Close()
	out := []Balance{}
	for rows.Next() {
		var b Balance
		if err := rows.Scan(&b.Currency, &b.AvailableMinor, &b.ReservedMinor); err != nil {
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

func Load(ctx context.Context, q db.Querier, id uuid.UUID) (posting.Posting, bool, error) {
	p := posting.Posting{ID: id}
	err := q.QueryRow(ctx, `SELECT source_event_id, kind, payment_id FROM postings WHERE id = $1`, id).
		Scan(&p.SourceEventID, &p.Kind, &p.PaymentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return posting.Posting{}, false, nil
	}
	if err != nil {
		return posting.Posting{}, false, fmt.Errorf("load posting %s: %w", id, err)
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
