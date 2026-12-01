package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/disputes/app"
	"github.com/Gandalff2k/PayFlow/internal/disputes/clients"
	"github.com/Gandalff2k/PayFlow/internal/disputes/httpapi"
	platform "github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
	"github.com/Gandalff2k/PayFlow/internal/platform/scheduler"
	"github.com/Gandalff2k/PayFlow/migrations"
)

func main() {
	platform.Main(platform.Options{Name: "disputes", Init: initDisputes}, migrations.Disputes())
}

func initDisputes(ctx context.Context, env platform.Env) (platform.Components, error) {
	databaseURL, err1 := config.Required("DATABASE_URL")
	brokers, err2 := config.Required("KAFKA_BROKERS")
	paymentsURL, err3 := config.Required("PAYMENTS_URL")
	billingURL, err4 := config.Required("BILLING_URL")
	ledgerURL, err5 := config.Required("LEDGER_URL")
	bankURL, err6 := config.Required("BANKSIM_URL")
	poll, err7 := config.Duration("DISPUTES_POLL_INTERVAL", 5*time.Second)
	fees, err8 := app.ParseFees(config.String("DISPUTE_FEES", app.DefaultFees))
	relayCfg, err9 := outbox.RelayConfigFromEnv()
	if err := errors.Join(err1, err2, err3, err4, err5, err6, err7, err8, err9); err != nil {
		return platform.Components{}, fmt.Errorf("config: %w", err)
	}
	banks := strings.Split(config.String("BANKS", "bank_a,bank_b,bank_c"), ",")

	pool, err := db.Connect(ctx, databaseURL)
	if err != nil {
		return platform.Components{}, err
	}
	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		pool.Close()
		return platform.Components{}, err
	}
	const timeout = 2 * time.Second
	svc := app.NewService(pool, app.Config{
		Banks: banks, Fees: fees, PollInterval: poll,
		StepLease: 30 * time.Second, StepBatch: 20, BaseBackoff: time.Second, MaxBackoff: time.Minute,
	}, clients.NewPayments(paymentsURL, timeout), clients.NewBilling(billingURL, timeout),
		clients.NewLedger(ledgerURL, timeout), clients.NewBank(bankURL, timeout), env.Log, env.Registry)
	deadlines := scheduler.NewWorker(pool, scheduler.Config{
		PollInterval: time.Second, BatchSize: 50, MaxAttempts: 10, BaseBackoff: time.Second,
	}, map[string]scheduler.Handler{app.TaskDeadline: svc.Deadline}, env.Log, env.Registry)
	relay := outbox.NewRelay(pool, producer, relayCfg, env.Log, env.Registry)

	return platform.Components{
		Checks: []httpx.Check{db.Check(pool)},
		Workers: []platform.Worker{
			{Name: "outbox-relay", Run: relay.Run},
			{Name: "deadlines", Run: deadlines.Run},
			{Name: "feed-poller", Run: svc.PollFeeds},
			{Name: "saga-steps", Run: svc.RunSteps},
		},
		Routes: httpapi.New(svc, env.Log, env.Registry).Routes,
		Close: func() {
			producer.Close()
			pool.Close()
		},
	}, nil
}
