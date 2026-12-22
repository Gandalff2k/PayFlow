package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/settlement/file"
)

const releaseBatch = 500

// book has the ledger book the file as the bank paid it, by its totals, whether or not every
// line matched: what did not match stays visible as the bank's receivable.
func (s *Service) book(ctx context.Context, c claimed) error {
	var (
		bank   string
		raw    []byte
		totals []file.Total
	)
	if err := s.pool.QueryRow(ctx, `SELECT bank, totals FROM files WHERE id = $1`, c.Key).Scan(&bank, &raw); err != nil {
		return fmt.Errorf("load file %s: %w", c.Key, err)
	}
	if err := json.Unmarshal(raw, &totals); err != nil {
		return fmt.Errorf("file totals: %w", err)
	}
	if len(totals) > 0 {
		cctx, cancel := s.callCtx(ctx)
		err := s.ledger.Settle(cctx, c.Key, bank, totals)
		cancel()
		if err != nil {
			return err
		}
	}
	return s.record(ctx, c, func(tx pgx.Tx, _ *afterCommit) (outcome, error) {
		if _, err := tx.Exec(ctx, `UPDATE files SET status = $2, updated_at = now() WHERE id = $1 AND status = $3`,
			c.Key, statusBooked, statusMatched); err != nil {
			return finished, fmt.Errorf("file booked: %w", err)
		}
		return finished, insertStep(ctx, tx, StepRelease, c.Key)
	})
}

// release makes the captures this file's matching settled available to their merchants, in
// batches. The ledger releases each capture once, so a repeated batch changes nothing.
func (s *Service) release(ctx context.Context, c claimed) error {
	rows, err := s.pool.Query(ctx, `
		SELECT item_ref FROM file_lines
		WHERE matched_in = $1 AND match_status = 'matched' AND type = $2
		ORDER BY item_ref`, c.Key, file.TypeCapture)
	if err != nil {
		return fmt.Errorf("matched captures: %w", err)
	}
	refs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("matched captures: %w", err)
	}
	ids := make([]uuid.UUID, 0, len(refs))
	for _, ref := range refs {
		id, perr := uuid.Parse(ref)
		if perr != nil {
			// The ledger booked it under this ref, so it is the ledger's own id; it cannot be a
			// payment we release.
			s.log.WarnContext(ctx, "matched capture with a non-uuid ref", slog.String("file_id", c.Key))
			continue
		}
		ids = append(ids, id)
	}
	for start := 0; start < len(ids); start += releaseBatch {
		cctx, cancel := s.callCtx(ctx)
		out, rerr := s.ledger.Release(cctx, c.Key, ids[start:min(start+releaseBatch, len(ids))])
		cancel()
		if rerr != nil {
			return rerr
		}
		if len(out.Unknown) > 0 {
			s.log.ErrorContext(ctx, "ledger has no capture for matched payments", slog.String("file_id", c.Key), slog.Int("count", len(out.Unknown)))
		}
		if len(out.NotPending) > 0 {
			s.log.WarnContext(ctx, "matched captures were never pending", slog.String("file_id", c.Key), slog.Int("count", len(out.NotPending)))
		}
	}
	return s.record(ctx, c, func(pgx.Tx, *afterCommit) (outcome, error) { return finished, nil })
}
