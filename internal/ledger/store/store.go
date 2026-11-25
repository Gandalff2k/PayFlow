package store

import (
	"context"
	"fmt"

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
}

// MerchantBalances shows what the platform owes the merchant: the account is a liability, so its
// credits (negative) are shown as a positive balance.
func MerchantBalances(ctx context.Context, q db.Querier, merchantID string) ([]Balance, error) {
	rows, err := q.Query(ctx, `
		SELECT currency, -sum(amount_minor)::bigint
		FROM entries WHERE account = $1
		GROUP BY currency ORDER BY currency`, posting.MerchantAvailable(merchantID))
	if err != nil {
		return nil, fmt.Errorf("balances: %w", err)
	}
	defer rows.Close()
	out := []Balance{}
	for rows.Next() {
		var b Balance
		if err := rows.Scan(&b.Currency, &b.AvailableMinor); err != nil {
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
