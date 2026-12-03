package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/billing/app"
	"github.com/Gandalff2k/PayFlow/internal/billing/consumer"
	"github.com/Gandalff2k/PayFlow/internal/billing/domain"
	"github.com/Gandalff2k/PayFlow/internal/billing/httpapi"
	"github.com/Gandalff2k/PayFlow/internal/contracts"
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
	platform.Main(platform.Options{Name: "billing", Init: initBilling}, migrations.Billing())
}

func initBilling(ctx context.Context, env platform.Env) (platform.Components, error) {
	databaseURL, err1 := config.Required("DATABASE_URL")
	brokers, err2 := config.Required("KAFKA_BROKERS")
	retries, err3 := config.Durations("BILLING_RETRY_SCHEDULE", []time.Duration{24 * time.Hour, 72 * time.Hour, 120 * time.Hour})
	poll, err4 := config.Duration("SCHEDULER_POLL_INTERVAL", 500*time.Millisecond)
	relayCfg, err5 := outbox.RelayConfigFromEnv()
	strategy, err6 := domain.ParseStrategyMode(config.String("BILLING_RETRY_STRATEGY", "fixed"))
	smart, err7 := domain.ParseSmartRule(config.String("BILLING_SMART_RETRY", "insufficient_funds=payday+1d;*=1d"))
	paydays, err8 := domain.ParsePaydays(config.String("BILLING_PAYDAYS", "month_days:1,15"))
	if err := errors.Join(err1, err2, err3, err4, err5, err6, err7, err8); err != nil {
		return platform.Components{}, fmt.Errorf("config: %w", err)
	}

	pool, err := db.Connect(ctx, databaseURL)
	if err != nil {
		return platform.Components{}, err
	}
	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		pool.Close()
		return platform.Components{}, err
	}
	svc := app.NewService(pool, domain.Retries{Fixed: retries, Smart: smart, Paydays: paydays}, strategy, env.Registry)
	outcomes, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: brokers,
		Group:   consumer.Name,
		Topics: map[string]string{
			contracts.TopicPaymentsEvents: contracts.TopicPaymentsEvents + ".dlq." + consumer.Name,
			contracts.TopicDisputesEvents: contracts.TopicDisputesEvents + ".dlq." + consumer.Name,
		},
		MaxAttempts:    5,
		BaseBackoff:    200 * time.Millisecond,
		HandlerTimeout: 10 * time.Second,
	}, consumer.Handler{Pool: pool, Billing: svc}.Handle, env.Log, env.Registry)
	if err != nil {
		producer.Close()
		pool.Close()
		return platform.Components{}, err
	}
	tasks := scheduler.NewWorker(pool, scheduler.Config{
		PollInterval: poll, BatchSize: 50, MaxAttempts: 10, BaseBackoff: time.Second,
	}, map[string]scheduler.Handler{app.TaskRenewal: svc.RenewalDue}, env.Log, env.Registry)
	relay := outbox.NewRelay(pool, producer, relayCfg, env.Log, env.Registry)

	return platform.Components{
		Checks: []httpx.Check{db.Check(pool)},
		Workers: []platform.Worker{
			{Name: "outbox-relay", Run: relay.Run},
			{Name: "scheduler", Run: tasks.Run},
			{Name: "payment-outcomes-consumer", Run: outcomes.Run},
		},
		Routes: httpapi.New(svc, env.Log, env.Registry).Routes,
		Close: func() {
			producer.Close()
			pool.Close()
		},
	}, nil
}
