package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	platform "github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
	"github.com/Gandalff2k/PayFlow/internal/platform/scheduler"
	"github.com/Gandalff2k/PayFlow/internal/settlement/app"
	"github.com/Gandalff2k/PayFlow/internal/settlement/clients"
	"github.com/Gandalff2k/PayFlow/internal/settlement/httpapi"
	"github.com/Gandalff2k/PayFlow/migrations"
)

func main() {
	platform.Main(platform.Options{Name: "settlement", Init: initSettlement}, migrations.Settlement())
}

func initSettlement(ctx context.Context, env platform.Env) (platform.Components, error) {
	databaseURL, err1 := config.Required("DATABASE_URL")
	brokers, err2 := config.Required("KAFKA_BROKERS")
	ledgerURL, err3 := config.Required("LEDGER_URL")
	bankURL, err4 := config.Required("BANKSIM_URL")
	period, err5 := config.Duration("SETTLEMENT_PERIOD", 24*time.Hour)
	fileDelay, err6 := config.Duration("FILE_DELAY", time.Hour)
	grace, err7 := config.Int("SETTLEMENT_GRACE_PERIODS", 2)
	payoutInterval, err8 := config.Duration("PAYOUT_INTERVAL", 24*time.Hour)
	relayCfg, err9 := outbox.RelayConfigFromEnv()
	if err := errors.Join(err1, err2, err3, err4, err5, err6, err7, err8, err9); err != nil {
		return platform.Components{}, fmt.Errorf("config: %w", err)
	}
	if period <= 0 || payoutInterval <= 0 || grace < 1 {
		return platform.Components{}, errors.New("config: SETTLEMENT_PERIOD and PAYOUT_INTERVAL must be positive, SETTLEMENT_GRACE_PERIODS at least 1")
	}
	railURL := config.String("PAYOUT_RAIL_URL", bankURL)
	banks := strings.Split(config.String("BANKS", "bank_a,bank_b,bank_c"), ",")
	// Must equal bank-sim's; logged so a mismatch is visible (smoke compares the two).
	env.Log.InfoContext(ctx, "settlement schedule", slog.String("settlement_period", period.String()),
		slog.Duration("file_delay", fileDelay), slog.Int("grace_periods", grace), slog.Duration("payout_interval", payoutInterval))

	pool, err := db.Connect(ctx, databaseURL)
	if err != nil {
		return platform.Components{}, err
	}
	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		pool.Close()
		return platform.Components{}, err
	}
	const timeout = 5 * time.Second
	bank := clients.NewBank(bankURL, railURL, timeout)
	svc := app.NewService(pool, app.Config{
		Banks: banks, Period: period, FileDelay: fileDelay, GracePeriods: int64(grace), PayoutInterval: payoutInterval,
		PollInterval: time.Second, StepLease: 30 * time.Second, FetchLease: 3 * time.Minute, StepBatch: 20,
		BaseBackoff: time.Second, MaxBackoff: time.Minute, CallTimeout: timeout, FileTimeout: 2 * time.Minute,
	}, bank, clients.NewLedger(ledgerURL, timeout), env.Log, env.Registry)
	if err = svc.Seed(ctx); err != nil {
		producer.Close()
		pool.Close()
		return platform.Components{}, err
	}
	tasks := scheduler.NewWorker(pool, scheduler.Config{
		PollInterval: time.Second, BatchSize: 50, MaxAttempts: 10, BaseBackoff: time.Second,
	}, map[string]scheduler.Handler{app.TaskFileDue: svc.FileDue, app.TaskPayoutRun: svc.PayoutRun}, env.Log, env.Registry)
	relay := outbox.NewRelay(pool, producer, relayCfg, env.Log, env.Registry)

	return platform.Components{
		Checks: []httpx.Check{db.Check(pool)},
		Workers: []platform.Worker{
			{Name: "outbox-relay", Run: relay.Run},
			{Name: "scheduler", Run: tasks.Run},
			{Name: "steps", Run: svc.RunSteps},
		},
		Routes: httpapi.New(svc, env.Log, env.Registry).Routes,
		Close: func() {
			producer.Close()
			pool.Close()
		},
	}, nil
}
