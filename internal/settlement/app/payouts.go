package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/settlement/clients"
)

// Payout statuses. Each non-final status names the one call its step makes next:
// reserving → ledger reserve; transferring → the rail; completing / cancelling → the ledger.
const (
	PayoutReserving    = "reserving"
	PayoutTransferring = "transferring"
	PayoutCompleting   = "completing"
	PayoutCancelling   = "cancelling"
	PayoutPaid         = "paid"
	PayoutFailed       = "failed"
	PayoutNothing      = "nothing"
)

// listPayouts asks the ledger who has money to be paid and starts one payout per merchant and
// currency. UNIQUE (run_id, merchant_id, currency) makes a repeated listing add nothing.
func (s *Service) listPayouts(ctx context.Context, c claimed) error {
	runID, err := uuid.Parse(c.Key)
	if err != nil {
		return fmt.Errorf("payout run key %q: %w", c.Key, err)
	}
	cctx, cancel := s.callCtx(ctx)
	payable, err := s.ledger.Payable(cctx)
	cancel()
	if err != nil {
		return err
	}
	return s.record(ctx, c, func(tx pgx.Tx, _ *afterCommit) (outcome, error) {
		for _, p := range payable {
			if _, err := money.ParseCurrency(p.Currency); err != nil {
				return finished, fmt.Errorf("payable balance: %w", err)
			}
			id, err := uuid.NewV7()
			if err != nil {
				return finished, fmt.Errorf("payout id: %w", err)
			}
			tag, err := tx.Exec(ctx, `
				INSERT INTO payouts (id, run_id, merchant_id, currency, status) VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (run_id, merchant_id, currency) DO NOTHING`, id, runID, p.MerchantID, p.Currency, PayoutReserving)
			if err != nil {
				return finished, fmt.Errorf("insert payout: %w", err)
			}
			if tag.RowsAffected() == 1 {
				if err = insertStep(ctx, tx, StepPayout, id.String()); err != nil {
					return finished, err
				}
			}
		}
		return finished, nil
	})
}

type payoutRow struct {
	id       uuid.UUID
	runID    uuid.UUID
	merchant string
	amount   money.Amount
	status   string
	railRef  string
	code     string
}

func loadPayout(ctx context.Context, q db.Querier, id uuid.UUID) (payoutRow, error) {
	p := payoutRow{id: id}
	var cur string
	err := q.QueryRow(ctx, `SELECT run_id, merchant_id, currency, amount_minor, status, rail_ref, failure_code FROM payouts WHERE id = $1`, id).
		Scan(&p.runID, &p.merchant, &cur, &p.amount.Minor, &p.status, &p.railRef, &p.code)
	if err != nil {
		return payoutRow{}, fmt.Errorf("load payout %s: %w", id, err)
	}
	c, err := money.ParseCurrency(cur)
	if err != nil {
		return payoutRow{}, err
	}
	p.amount.Currency = c
	return p, nil
}

// payout makes the one call the payout's status asks for and records where that leaves it. A
// crash after a call repeats it, which every callee treats as a repeat.
func (s *Service) payout(ctx context.Context, c claimed) error {
	id, err := uuid.Parse(c.Key)
	if err != nil {
		return fmt.Errorf("payout key %q: %w", c.Key, err)
	}
	p, err := loadPayout(ctx, s.pool, id)
	if err != nil {
		return err
	}
	cctx, cancel := s.callCtx(ctx)
	defer cancel()
	next := p
	switch p.status {
	case PayoutReserving:
		amount, rerr := s.ledger.Reserve(cctx, p.id, p.merchant, p.amount.Currency)
		switch {
		case errors.Is(rerr, clients.ErrNothingToPay):
			next.status = PayoutNothing
		case rerr != nil:
			return rerr
		default:
			next.status, next.amount = PayoutTransferring, amount
		}
	case PayoutTransferring:
		res, rerr := s.bank.Payout(cctx, p.id, p.merchant, p.amount)
		if rerr != nil {
			return rerr
		}
		if res.Status == "paid" {
			next.status, next.railRef = PayoutCompleting, res.RailRef
		} else {
			next.status, next.code = PayoutCancelling, res.Code
		}
	case PayoutCompleting:
		if err = s.ledger.Complete(cctx, p.id); err != nil {
			return err
		}
		next.status = PayoutPaid
	case PayoutCancelling:
		if err = s.ledger.Cancel(cctx, p.id); err != nil {
			return err
		}
		next.status = PayoutFailed
	}
	return s.record(ctx, c, func(tx pgx.Tx, fx *afterCommit) (outcome, error) {
		if next == p {
			return finished, nil
		}
		if _, updErr := tx.Exec(ctx, `
			UPDATE payouts SET status = $2, amount_minor = $3, rail_ref = $4, failure_code = $5, updated_at = now()
			WHERE id = $1`, p.id, next.status, next.amount.Minor, next.railRef, next.code); updErr != nil {
			return finished, fmt.Errorf("update payout: %w", updErr)
		}
		causation := "payout:" + p.id.String()
		switch next.status {
		case PayoutPaid:
			err = s.publish(ctx, tx, p.merchant, contracts.TypePayoutCompleted, p.id, causation, contracts.PayoutCompleted{
				PayoutID: p.id, MerchantID: p.merchant, Amount: next.amount, RunID: p.runID, RailRef: next.railRef,
			})
		case PayoutFailed:
			err = s.publish(ctx, tx, p.merchant, contracts.TypePayoutFailed, p.id, causation, contracts.PayoutFailed{
				PayoutID: p.id, MerchantID: p.merchant, Amount: next.amount, RunID: p.runID, Code: next.code,
			})
		case PayoutNothing:
		default:
			return again, nil
		}
		if err != nil {
			return finished, err
		}
		fx.add(func() { s.payouts.WithLabelValues(next.status).Inc() })
		return finished, nil
	})
}
