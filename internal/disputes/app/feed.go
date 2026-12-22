package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/disputes/clients"
	"github.com/Gandalff2k/PayFlow/internal/disputes/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
)

const feedPage = 100

// PollFeeds reads every bank's notice feed until ctx ends. Replicas may fetch the same page; only
// the one whose cursor is still unchanged applies it, and the notice's primary key backs that up.
func (s *Service) PollFeeds(ctx context.Context) error {
	t := time.NewTicker(s.cfg.PollInterval)
	defer t.Stop()
	for {
		for _, bank := range s.cfg.Banks {
			for {
				more, err := s.PollOnce(ctx, bank)
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if err != nil {
					s.log.WarnContext(ctx, "dispute feed poll failed", slog.String("bank", bank), slog.Any("error", err))
				}
				if !more || err != nil {
					break
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

// PollOnce reads one page after the stored cursor and applies it. more is true when the page was
// full, the cursor was reset, or the page was dropped, so the caller reads again at once.
func (s *Service) PollOnce(ctx context.Context, bank string) (bool, error) {
	readEpoch, after, err := s.cursor(ctx, bank)
	if err != nil {
		return false, err
	}
	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	feed, err := s.bank.Notices(callCtx, bank, after, feedPage)
	if err != nil {
		return false, err
	}
	more := false
	var fx afterCommit
	err = db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		var epoch string
		var stored int
		if lockErr := tx.QueryRow(ctx, `SELECT epoch, after_seq FROM feed_cursors WHERE bank = $1 FOR UPDATE`, bank).Scan(&epoch, &stored); lockErr != nil {
			return fmt.Errorf("lock cursor: %w", lockErr)
		}
		if epoch != readEpoch || stored != after {
			// Another replica moved or reset the cursor after this page was fetched. The page may
			// start past the cursor (applying it would skip notices for good) or belong to an
			// old epoch, so it is dropped and the feed read again from the cursor.
			more = true
			return nil
		}
		if epoch != feed.Epoch {
			// The bank restarted its feed (bank-sim keeps it in memory). Case ids are random, so
			// reading the new feed from the start collides with nothing.
			more = epoch != ""
			_, resetErr := tx.Exec(ctx, `UPDATE feed_cursors SET epoch = $2, after_seq = 0 WHERE bank = $1`, bank, feed.Epoch)
			if resetErr != nil || more {
				return resetErr
			}
		}
		last := stored
		for _, n := range feed.Notices {
			if applyErr := s.applyNotice(ctx, tx, &fx, bank, n); applyErr != nil {
				return fmt.Errorf("notice %s/%d: %w", bank, n.Seq, applyErr)
			}
			last = n.Seq
		}
		if _, moveErr := tx.Exec(ctx, `UPDATE feed_cursors SET after_seq = $2 WHERE bank = $1`, bank, last); moveErr != nil {
			return fmt.Errorf("move cursor: %w", moveErr)
		}
		more = more || len(feed.Notices) == feedPage
		return nil
	})
	if err == nil {
		fx.run()
	}
	return more, err
}

func (s *Service) cursor(ctx context.Context, bank string) (epoch string, after int, err error) {
	err = s.pool.QueryRow(ctx, `
		INSERT INTO feed_cursors (bank) VALUES ($1)
		ON CONFLICT (bank) DO UPDATE SET bank = EXCLUDED.bank
		RETURNING epoch, after_seq`, bank).Scan(&epoch, &after)
	if err != nil {
		return "", 0, fmt.Errorf("cursor %s: %w", bank, err)
	}
	return epoch, after, nil
}

func (s *Service) applyNotice(ctx context.Context, tx pgx.Tx, fx *afterCommit, bank string, n clients.Notice) error {
	payload, err := json.Marshal(n)
	if err != nil {
		return fmt.Errorf("encode notice: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO bank_notices (bank, case_id, type, seq, payload) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT DO NOTHING`, bank, n.CaseID, n.Type, n.Seq, payload)
	if err != nil {
		return fmt.Errorf("record notice: %w", err)
	}
	if tag.RowsAffected() == 0 {
		fx.add(func() { s.notices.WithLabelValues(n.Type, "duplicate").Inc() })
		return nil
	}
	fx.add(func() { s.notices.WithLabelValues(n.Type, "applied").Inc() })

	if n.Type == "opened" {
		return s.open(ctx, tx, fx, bank, n)
	}
	var id uuid.UUID
	err = tx.QueryRow(ctx, `SELECT id FROM disputes WHERE bank = $1 AND case_id = $2`, bank, n.CaseID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		s.log.WarnContext(ctx, "notice for an unknown case", slog.String("bank", bank), slog.String("case_id", n.CaseID), slog.String("type", n.Type))
		return nil
	}
	if err != nil {
		return fmt.Errorf("find dispute: %w", err)
	}
	d, err := lockDispute(ctx, tx, id)
	if err != nil {
		return err
	}
	var apply transition
	switch n.Type {
	case "resolved":
		won := n.Outcome == "won"
		apply = func(d domain.Dispute) (domain.Dispute, []domain.Event, error) {
			d, e := domain.Resolved(d, won)
			return d, e, nil
		}
	case "withdrawn":
		apply = func(d domain.Dispute) (domain.Dispute, []domain.Event, error) {
			d, e := domain.Withdrawn(d)
			return d, e, nil
		}
	default:
		s.log.WarnContext(ctx, "unknown notice type", slog.String("type", n.Type))
		return nil
	}
	_, err = s.change(ctx, tx, fx, d, apply, fmt.Sprintf("notice:%s:%s:%s", bank, n.CaseID, n.Type))
	return err
}

func (s *Service) open(ctx context.Context, tx pgx.Tx, fx *afterCommit, bank string, n clients.Notice) error {
	paymentID, err := uuid.Parse(n.Reference)
	if n.Amount == nil || n.RespondBy == nil || !domain.Reasons[n.Reason] {
		err = errors.Join(err, errors.New("opened notice without amount, respond_by or a known reason"))
	}
	if err != nil {
		// A notice we cannot read is the bank's problem, not a reason to stop the feed.
		s.log.ErrorContext(ctx, "unreadable chargeback notice", slog.String("bank", bank), slog.String("case_id", n.CaseID), slog.Any("error", err))
		return nil
	}
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("dispute id: %w", err)
	}
	d := domain.Open(id, domain.Opened{
		Bank: bank, CaseID: n.CaseID, PaymentID: paymentID, Amount: *n.Amount, Reason: n.Reason, RespondBy: *n.RespondBy,
	}, s.fee(n.Amount.Currency), s.now())
	created, err := insertDispute(ctx, tx, d)
	if err != nil || !created {
		return err
	}
	fx.add(func() { s.opened.WithLabelValues(fmt.Sprint(d.Fraud)).Inc() })
	return insertStep(ctx, tx, d.ID, domain.Next(d))
}
