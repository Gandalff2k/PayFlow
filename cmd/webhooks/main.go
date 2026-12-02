package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	platform "github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/webhooks"
	"github.com/Gandalff2k/PayFlow/migrations"
)

func main() {
	platform.Main(platform.Options{Name: "webhooks", Init: initWebhooks}, migrations.Webhooks())
}

func initWebhooks(ctx context.Context, env platform.Env) (platform.Components, error) {
	databaseURL, err1 := config.Required("DATABASE_URL")
	brokers, err2 := config.Required("KAFKA_BROKERS")
	retries, err3 := config.Durations("WEBHOOK_RETRY_SCHEDULE",
		[]time.Duration{10 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute, time.Hour, 6 * time.Hour})
	timeout, err4 := config.Duration("WEBHOOK_TIMEOUT", 5*time.Second)
	poll, err5 := config.Duration("DELIVERY_POLL_INTERVAL", 500*time.Millisecond)
	lease, err6 := config.Duration("DELIVERY_LEASE", 30*time.Second)
	if err := errors.Join(err1, err2, err3, err4, err5, err6); err != nil {
		return platform.Components{}, fmt.Errorf("config: %w", err)
	}
	if lease <= timeout {
		return platform.Components{}, fmt.Errorf("config: DELIVERY_LEASE (%s) must exceed WEBHOOK_TIMEOUT (%s)", lease, timeout)
	}

	pool, err := db.Connect(ctx, databaseURL)
	if err != nil {
		return platform.Components{}, err
	}
	dlq := func(topic string) string { return topic + ".dlq." + webhooks.ConsumerName }
	fanout, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: brokers,
		Group:   webhooks.ConsumerName,
		Topics: map[string]string{
			contracts.TopicPaymentsEvents: dlq(contracts.TopicPaymentsEvents),
			contracts.TopicBillingEvents:  dlq(contracts.TopicBillingEvents),
			contracts.TopicDisputesEvents: dlq(contracts.TopicDisputesEvents),
			// settlement.discrepancy_found shares the topic and is ignored: it belongs to no merchant.
			contracts.TopicSettlementEvents: dlq(contracts.TopicSettlementEvents),
		},
		MaxAttempts:    5,
		BaseBackoff:    200 * time.Millisecond,
		HandlerTimeout: 10 * time.Second,
	}, webhooks.Fanout{Pool: pool}.Handle, env.Log, env.Registry)
	if err != nil {
		pool.Close()
		return platform.Components{}, err
	}
	dispatcher := webhooks.NewDispatcher(pool, webhooks.DispatcherConfig{
		PollInterval: poll, BatchSize: 20, Lease: lease, Timeout: timeout, Retries: retries,
	}, env.Log, env.Registry)

	return platform.Components{
		Checks: []httpx.Check{db.Check(pool)},
		Workers: []platform.Worker{
			{Name: "events-consumer", Run: fanout.Run},
			{Name: "dispatcher", Run: dispatcher.Run},
		},
		Routes: webhooks.API{Store: webhooks.Store{Pool: pool}, Log: env.Log}.Routes,
		Close:  pool.Close,
	}, nil
}
