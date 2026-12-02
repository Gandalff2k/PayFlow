// Package app runs settlement: it ingests each bank's settlement files, reconciles them against
// the ledger's books, has the ledger book what the bank paid, and pays merchants out.
package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
	"github.com/Gandalff2k/PayFlow/internal/platform/scheduler"
	"github.com/Gandalff2k/PayFlow/internal/settlement/clients"
	"github.com/Gandalff2k/PayFlow/internal/settlement/file"
)

type Bank interface {
	File(ctx context.Context, bank string, period int64) (io.ReadCloser, error)
	Payout(ctx context.Context, payoutID uuid.UUID, merchantID string, amount money.Amount) (clients.PayoutResult, error)
}

type Ledger interface {
	ReceivableItems(ctx context.Context, bank, after string, limit int) (clients.FeedPage, error)
	Settle(ctx context.Context, fileID, bank string, totals []file.Total) error
	Release(ctx context.Context, fileID string, paymentIDs []uuid.UUID) (clients.Released, error)
	Payable(ctx context.Context) ([]clients.Payable, error)
	Reserve(ctx context.Context, payoutID uuid.UUID, merchantID string, cur money.Currency) (money.Amount, error)
	Complete(ctx context.Context, payoutID uuid.UUID) error
	Cancel(ctx context.Context, payoutID uuid.UUID) error
}

type Config struct {
	Banks []string
	// Period and FileDelay must equal bank-sim's: they decide when a period's file is asked for.
	Period         time.Duration
	FileDelay      time.Duration
	GracePeriods   int64
	PayoutInterval time.Duration

	PollInterval time.Duration
	StepLease    time.Duration
	FetchLease   time.Duration
	StepBatch    int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	CallTimeout  time.Duration
	FileTimeout  time.Duration
}

const (
	TaskFileDue   = "file_due"
	TaskPayoutRun = "payout_run"

	payoutRunKey = "payouts"
)

type Service struct {
	pool   *pgxpool.Pool
	cfg    Config
	bank   Bank
	ledger Ledger
	log    *slog.Logger
	now    func() time.Time

	files         *prometheus.CounterVec
	lines         *prometheus.CounterVec
	discrepancies *prometheus.CounterVec
	ingestTime    *prometheus.HistogramVec
	matchTime     *prometheus.HistogramVec
	openGauge     *prometheus.GaugeVec
	payouts       *prometheus.CounterVec
	steps         *prometheus.CounterVec
	oldest        prometheus.Gauge
}

func NewService(pool *pgxpool.Pool, cfg Config, bank Bank, ledger Ledger, log *slog.Logger, reg prometheus.Registerer) *Service {
	durations := []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 20, 30, 60}
	s := &Service{
		pool: pool, cfg: cfg, bank: bank, ledger: ledger, log: log, now: time.Now,
		files: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "settlement_files_total", Help: "Settlement file fetches by bank and result.",
		}, []string{"bank", "result"}),
		lines: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "settlement_file_lines_total", Help: "File lines settled by matching, by bank and result.",
		}, []string{"bank", "result"}),
		discrepancies: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "settlement_discrepancies_total", Help: "Discrepancies raised by reconciliation, by bank and kind.",
		}, []string{"bank", "kind"}),
		ingestTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "settlement_ingest_duration_seconds", Help: "Time to stream a file into the database.", Buckets: durations,
		}, []string{"bank"}),
		matchTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "settlement_match_duration_seconds", Help: "Time to match a file against the books.", Buckets: durations,
		}, []string{"bank"}),
		openGauge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "settlement_open_discrepancies", Help: "Discrepancies still open, by bank.",
		}, []string{"bank"}),
		payouts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "settlement_payouts_total", Help: "Payouts that reached an end, by result.",
		}, []string{"result"}),
		steps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "settlement_steps_total", Help: "Step executions by kind and result.",
		}, []string{"kind", "result"}),
		oldest: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "settlement_steps_oldest_pending_seconds", Help: "Age of the oldest pending step.",
		}),
	}
	reg.MustRegister(s.files, s.lines, s.discrepancies, s.ingestTime, s.matchTime, s.openGauge, s.payouts, s.steps, s.oldest)
	return s
}

// afterCommit holds a transaction's metric updates until it commits.
type afterCommit []func()

func (a *afterCommit) add(f func()) { *a = append(*a, f) }

func (a afterCommit) run() {
	for _, f := range a {
		f()
	}
}

// periodOf: period P covers [P·Period, (P+1)·Period) since the Unix epoch, as bank-sim counts.
func (s *Service) periodOf(t time.Time) int64 { return t.UnixNano() / s.cfg.Period.Nanoseconds() }

func (s *Service) fileReadyAt(p int64) time.Time {
	return time.Unix(0, (p+1)*s.cfg.Period.Nanoseconds()).Add(s.cfg.FileDelay)
}

type filePayload struct {
	Period int64 `json:"period"`
}

// Seed creates the recurring tasks on first start: each bank's file of the current period, and
// the payout run. Existing tasks are left alone, so replicas and restarts keep their schedule.
func (s *Service) Seed(ctx context.Context) error {
	now := s.now()
	period := s.periodOf(now)
	for _, bank := range s.cfg.Banks {
		payload, _ := json.Marshal(filePayload{Period: period})
		if _, err := s.pool.Exec(ctx, `
			INSERT INTO scheduled_tasks (kind, key, due_at, payload) VALUES ($1, $2, $3, $4)
			ON CONFLICT (kind, key) DO NOTHING`, TaskFileDue, bank, s.fileReadyAt(period), payload); err != nil {
			return fmt.Errorf("seed file task %s: %w", bank, err)
		}
	}
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO scheduled_tasks (kind, key, due_at, payload) VALUES ($1, $2, $3, '{}')
		ON CONFLICT (kind, key) DO NOTHING`, TaskPayoutRun, payoutRunKey, now.Add(s.cfg.PayoutInterval)); err != nil {
		return fmt.Errorf("seed payout run: %w", err)
	}
	return nil
}

// FileDue is the scheduler handler for a period's file: it adds the fetch step and schedules the
// next period. The download happens in the step, outside the scheduler's transaction.
func (s *Service) FileDue(ctx context.Context, tx pgx.Tx, task scheduler.Task) error {
	var p filePayload
	if err := json.Unmarshal(task.Payload, &p); err != nil {
		return fmt.Errorf("file task payload: %w", err)
	}
	if err := insertStep(ctx, tx, StepFetch, fetchKey(task.Key, p.Period)); err != nil {
		return err
	}
	return scheduler.Schedule(ctx, tx, TaskFileDue, task.Key, s.fileReadyAt(p.Period+1), filePayload{Period: p.Period + 1})
}

// PayoutRun is the scheduler handler for payouts: it records a run and its listing step. The
// ledger is asked for balances in the step, with no rows locked.
func (s *Service) PayoutRun(ctx context.Context, tx pgx.Tx, task scheduler.Task) error {
	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("run id: %w", err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO payout_runs (id) VALUES ($1)`, id); err != nil {
		return fmt.Errorf("insert payout run: %w", err)
	}
	if err = insertStep(ctx, tx, StepPayoutRun, id.String()); err != nil {
		return err
	}
	return scheduler.Schedule(ctx, tx, TaskPayoutRun, task.Key, s.now().Add(s.cfg.PayoutInterval), struct{}{})
}

// RequestFile asks for a period's file now, for ops and for files outside the schedule.
func (s *Service) RequestFile(ctx context.Context, bank string, period int64) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO steps (kind, key, status) VALUES ($1, $2, 'pending') ON CONFLICT DO NOTHING`,
		StepFetch, fetchKey(bank, period))
	if err != nil {
		return fmt.Errorf("request file: %w", err)
	}
	return nil
}

// RunPayoutsNow starts a payout run without waiting for the schedule.
func (s *Service) RunPayoutsNow(ctx context.Context) (uuid.UUID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.Nil, fmt.Errorf("run id: %w", err)
	}
	err = db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		if _, insErr := tx.Exec(ctx, `INSERT INTO payout_runs (id) VALUES ($1)`, id); insErr != nil {
			return fmt.Errorf("insert payout run: %w", insErr)
		}
		return insertStep(ctx, tx, StepPayoutRun, id.String())
	})
	return id, err
}

func fetchKey(bank string, period int64) string { return bank + "/" + strconv.FormatInt(period, 10) }

func parseFetchKey(key string) (string, int64, error) {
	bank, p, ok := strings.Cut(key, "/")
	period, err := strconv.ParseInt(p, 10, 64)
	if !ok || err != nil || bank == "" {
		return "", 0, fmt.Errorf("fetch step key %q", key)
	}
	return bank, period, nil
}

func (s *Service) publish(ctx context.Context, tx pgx.Tx, key, typ string, aggregate uuid.UUID, causation string, data any) error {
	m, err := contracts.Encode(contracts.Event{
		Topic: contracts.TopicSettlementEvents, Key: key, Type: typ, AggregateID: aggregate, AggregateSeq: 1,
		CausationID: causation, OccurredAt: s.now(), Producer: "settlement", Data: data,
	})
	if err != nil {
		return err
	}
	return outbox.Write(ctx, tx, outbox.Message{Topic: m.Topic, Key: m.Key, Payload: m.Payload, Headers: m.Headers})
}
