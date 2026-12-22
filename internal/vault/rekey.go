package vault

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
)

type RekeyStats struct{ Rekeyed, Batches int }

// Rekey moves every card sealed with another key onto the active one, a batch per transaction,
// until none is left. It runs next to serving replicas: a card is rewritten in one UPDATE, so a
// detokenize sees the old or the new sealing, both of which open while the old key is configured.
// Rows another run holds are skipped, so two runs share the work instead of waiting.
func (s *Service) Rekey(ctx context.Context, batch int, log *slog.Logger) (RekeyStats, error) {
	var stats RekeyStats
	for {
		n, err := s.store.rekeyBatch(ctx, s.keys.Active(), batch, s.reseal)
		if err != nil {
			return stats, err
		}
		if n == 0 {
			return stats, nil
		}
		stats.Rekeyed += n
		stats.Batches++
		log.InfoContext(ctx, "rekey batch", slog.Int("cards", n), slog.Int("total", stats.Rekeyed))
	}
}

func (s *Service) reseal(r row) (row, error) {
	pan, err := s.keys.Open(r.keyID, r.token, r.nonce, r.ciphertext)
	if err != nil {
		return row{}, fmt.Errorf("card %s: %w", r.token, err)
	}
	r.keyID, r.nonce, r.ciphertext, err = s.keys.Seal(r.token, pan)
	clear(pan)
	return r, err
}

func (s *Store) rekeyBatch(ctx context.Context, active string, limit int, reseal func(row) (row, error)) (int, error) {
	n := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT token, key_id, nonce, ciphertext FROM cards
			WHERE key_id <> $1
			ORDER BY token
			LIMIT $2
			FOR UPDATE SKIP LOCKED`, active, limit)
		if err != nil {
			return fmt.Errorf("claim cards: %w", err)
		}
		claimed, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
			var c row
			return c, r.Scan(&c.token, &c.keyID, &c.nonce, &c.ciphertext)
		})
		if err != nil {
			return fmt.Errorf("claim cards: %w", err)
		}
		for _, c := range claimed {
			sealed, err := reseal(c)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE cards SET key_id = $2, nonce = $3, ciphertext = $4 WHERE token = $1`,
				sealed.token, sealed.keyID, sealed.nonce, sealed.ciphertext); err != nil {
				return fmt.Errorf("update card %s: %w", c.token, err)
			}
		}
		n = len(claimed)
		return nil
	})
	return n, err
}

// CardsByKey counts the cards sealed with each key: after a rekey, none is left on the old one.
func (s *Store) CardsByKey(ctx context.Context) (map[string]int64, error) {
	rows, err := s.pool.Query(ctx, `SELECT key_id, count(*) FROM cards GROUP BY key_id`)
	if err != nil {
		return nil, fmt.Errorf("cards by key: %w", err)
	}
	counts := map[string]int64{}
	var id string
	var n int64
	_, err = pgx.ForEachRow(rows, []any{&id, &n}, func() error {
		counts[id] = n
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("cards by key: %w", err)
	}
	return counts, nil
}
