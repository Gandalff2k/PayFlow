package vault

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{ pool *pgxpool.Pool }

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

type row struct {
	token, fingerprint, keyID string
	nonce, ciphertext         []byte
	last4, brand              string
	expMonth, expYear         int
}

func (s *Store) insert(ctx context.Context, r row) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO cards (token, fingerprint, key_id, nonce, ciphertext, last4, brand, exp_month, exp_year)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		r.token, r.fingerprint, r.keyID, r.nonce, r.ciphertext, r.last4, r.brand, r.expMonth, r.expYear)
	if err != nil {
		return fmt.Errorf("insert card %s: %w", r.token, err)
	}
	return nil
}

func (s *Store) get(ctx context.Context, token string) (row, bool, error) {
	r := row{token: token}
	err := s.pool.QueryRow(ctx, `
		SELECT fingerprint, key_id, nonce, ciphertext, last4, brand, exp_month, exp_year
		FROM cards WHERE token = $1`, token).
		Scan(&r.fingerprint, &r.keyID, &r.nonce, &r.ciphertext, &r.last4, &r.brand, &r.expMonth, &r.expYear)
	if errors.Is(err, pgx.ErrNoRows) {
		return row{}, false, nil
	}
	if err != nil {
		return row{}, false, fmt.Errorf("get card %s: %w", token, err)
	}
	return r, true, nil
}
