// Package app runs the dispute saga: it applies bank notices, merchant answers and the deadline
// to disputes, and executes the saga's steps under a lease.
package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/disputes/clients"
	"github.com/Gandalff2k/PayFlow/internal/disputes/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
	"github.com/Gandalff2k/PayFlow/internal/platform/scheduler"
)

type Payments interface {
	Get(ctx context.Context, id uuid.UUID) (clients.Payment, error)
}

type Billing interface {
	Subscription(ctx context.Context, merchantID string, id uuid.UUID) (json.RawMessage, error)
}

type Ledger interface {
	Freeze(ctx context.Context, disputeID, paymentID uuid.UUID, merchantID string, amount money.Amount) error
	Release(ctx context.Context, disputeID uuid.UUID) error
	Debit(ctx context.Context, disputeID uuid.UUID, bank, caseID string, fee money.Amount) error
}

type Bank interface {
	Notices(ctx context.Context, bank string, after, limit int) (clients.Feed, error)
	Respond(ctx context.Context, bank, caseID, action string, evidence any) error
}

type Config struct {
	Banks        []string
	Fees         map[money.Currency]money.Amount
	PollInterval time.Duration
	StepLease    time.Duration
	StepBatch    int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
}

type Service struct {
	pool     *pgxpool.Pool
	cfg      Config
	payments Payments
	billing  Billing
	ledger   Ledger
	bank     Bank
	log      *slog.Logger
	now      func() time.Time

	notices  *prometheus.CounterVec
	opened   *prometheus.CounterVec
	closed   *prometheus.CounterVec
	steps    *prometheus.CounterVec
	duration *prometheus.HistogramVec
	oldest   prometheus.Gauge
}

func NewService(pool *pgxpool.Pool, cfg Config, payments Payments, billing Billing, ledger Ledger, bank Bank, log *slog.Logger, reg prometheus.Registerer) *Service {
	s := &Service{
		pool: pool, cfg: cfg, payments: payments, billing: billing, ledger: ledger, bank: bank, log: log, now: time.Now,
		notices: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "disputes_notices_total", Help: "Bank notices read from the feeds, by type and whether they were new.",
		}, []string{"type", "result"}),
		opened: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "disputes_opened_total", Help: "Disputes opened from bank notices.",
		}, []string{"fraud"}),
		closed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "disputes_closed_total", Help: "Disputes that reached an outcome, by status.",
		}, []string{"status"}),
		steps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "disputes_steps_total", Help: "Saga step executions by step and result.",
		}, []string{"step", "result"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "disputes_step_duration_seconds", Help: "Duration of a saga step's outbound call.",
			Buckets: prometheus.DefBuckets,
		}, []string{"step"}),
		oldest: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "disputes_step_oldest_pending_seconds", Help: "Age of the oldest pending saga step.",
		}),
	}
	reg.MustRegister(s.notices, s.opened, s.closed, s.steps, s.duration, s.oldest)
	return s
}

// transition is the shape of every saga input: it turns a locked dispute into its next state and
// the integration events to publish.
type transition func(domain.Dispute) (domain.Dispute, []domain.Event, error)

// afterCommit holds a transaction's metric updates until it commits, so a transaction that rolls
// back and runs again is counted once.
type afterCommit []func()

func (a *afterCommit) add(f func()) { *a = append(*a, f) }

func (a afterCommit) run() {
	for _, f := range a {
		f()
	}
}

// change applies one input to a locked dispute: it saves the result, writes its events to the
// outbox, keeps the deadline task in line with the status, and adds the next step when none is
// in flight. Every input goes through here, so the saga's rules live in the domain only.
func (s *Service) change(ctx context.Context, tx pgx.Tx, fx *afterCommit, before domain.Dispute, apply transition, causation string) (domain.Dispute, error) {
	after, events, err := apply(before)
	if err != nil {
		return before, err
	}
	if err = saveDispute(ctx, tx, after); err != nil {
		return before, err
	}
	if err = s.publish(ctx, tx, after, events, causation); err != nil {
		return before, err
	}
	if err = s.syncDeadline(ctx, tx, before, after); err != nil {
		return before, err
	}
	pending, err := hasPendingStep(ctx, tx, after.ID)
	if err != nil {
		return before, err
	}
	if !pending {
		if next := domain.Next(after); next != "" {
			if err = insertStep(ctx, tx, after.ID, next); err != nil {
				return before, err
			}
		}
	}
	if !before.Status.Closed() && after.Status.Closed() {
		fx.add(func() { s.closed.WithLabelValues(string(after.Status)).Inc() })
	}
	return after, nil
}

func (s *Service) syncDeadline(ctx context.Context, tx pgx.Tx, before, after domain.Dispute) error {
	waiting := func(d domain.Dispute) bool { return d.Status == domain.StatusNeedsResponse }
	switch {
	case !waiting(before) && waiting(after):
		return scheduler.Schedule(ctx, tx, TaskDeadline, after.ID.String(), after.RespondBy, struct{}{})
	case waiting(before) && !waiting(after):
		return scheduler.Cancel(ctx, tx, TaskDeadline, after.ID.String())
	}
	return nil
}

func (s *Service) publish(ctx context.Context, tx pgx.Tx, d domain.Dispute, events []domain.Event, causation string) error {
	msgs := make([]outbox.Message, 0, len(events))
	for i, e := range events {
		m, err := contracts.Encode(contracts.Event{
			Topic: contracts.TopicDisputesEvents, Key: d.PaymentID.String(), Type: e.Type,
			AggregateID: d.ID, AggregateSeq: d.Version + 1 + i, CausationID: causation,
			OccurredAt: s.now(), Producer: "disputes", Data: e.Data,
		})
		if err != nil {
			return err
		}
		msgs = append(msgs, outbox.Message{Topic: m.Topic, Key: m.Key, Payload: m.Payload, Headers: m.Headers})
	}
	return outbox.Write(ctx, tx, msgs...)
}

func (s *Service) fee(c money.Currency) money.Amount {
	if f, ok := s.cfg.Fees[c]; ok {
		return f
	}
	return money.Zero(c)
}

// Respond is the merchant's answer. The deadline task is locked before the dispute, so the
// deadline and the merchant cannot both win.
func (s *Service) Respond(ctx context.Context, merchantID string, id uuid.UUID, action string, evidence *domain.Evidence) (DisputeJSON, error) {
	var fx afterCommit
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		d, err := lockDispute(ctx, tx, id)
		if err != nil {
			return err
		}
		if d.MerchantID != merchantID {
			return ErrNotFound
		}
		_, err = s.change(ctx, tx, &fx, d, func(d domain.Dispute) (domain.Dispute, []domain.Event, error) {
			return domain.Respond(d, action, evidence, s.now())
		}, "merchant:"+id.String())
		return err
	})
	if err != nil {
		return DisputeJSON{}, err
	}
	fx.run()
	out, _, err := s.Get(ctx, merchantID, id)
	return out, err
}

// Deadline is the scheduler handler: it runs in the claim transaction with the task row locked.
func (s *Service) Deadline(ctx context.Context, tx pgx.Tx, task scheduler.Task) error {
	id, err := uuid.Parse(task.Key)
	if err != nil {
		return fmt.Errorf("deadline task key %q: %w", task.Key, err)
	}
	d, err := scanDispute(tx.QueryRow(ctx, `SELECT `+disputeColumns+` FROM disputes WHERE id = $1 FOR UPDATE`, id))
	if err != nil {
		return err
	}
	if err = loadDone(ctx, tx, &d); err != nil {
		return err
	}
	var fx afterCommit
	_, err = s.change(ctx, tx, &fx, d, func(d domain.Dispute) (domain.Dispute, []domain.Event, error) {
		d, e := domain.Deadline(d, s.now())
		return d, e, nil
	}, "deadline:"+id.String())
	if err != nil {
		return err
	}
	// The scheduler commits after the handler returns. If that commit fails, the task runs again
	// and is counted twice; the handler has no later point to count from.
	fx.run()
	return nil
}
