package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/ledger/consumer"
	"github.com/Gandalff2k/PayFlow/internal/ledger/httpapi"
	platform "github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/migrations"
)

func main() {
	platform.Main(platform.Options{Name: "ledger", Init: initLedger}, migrations.Ledger())
}

func initLedger(ctx context.Context, env platform.Env) (platform.Components, error) {
	databaseURL, err1 := config.Required("DATABASE_URL")
	brokers, err2 := config.Required("KAFKA_BROKERS")
	attempts, err3 := config.Int("CONSUMER_MAX_ATTEMPTS", 5)
	if err := errors.Join(err1, err2, err3); err != nil {
		return platform.Components{}, fmt.Errorf("config: %w", err)
	}
	pool, err := db.Connect(ctx, databaseURL)
	if err != nil {
		return platform.Components{}, err
	}
	c, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:        brokers,
		Group:          consumer.Name,
		Topics:         map[string]string{contracts.TopicPaymentsEvents: contracts.TopicPaymentsEvents + ".dlq." + consumer.Name},
		MaxAttempts:    attempts,
		BaseBackoff:    200 * time.Millisecond,
		HandlerTimeout: 10 * time.Second,
	}, consumer.Handler{Pool: pool}.Handle, env.Log, env.Registry)
	if err != nil {
		pool.Close()
		return platform.Components{}, err
	}
	return platform.Components{
		Checks:  []httpx.Check{db.Check(pool)},
		Workers: []platform.Worker{{Name: "payments-events-consumer", Run: c.Run}},
		Routes:  httpapi.Handler{Pool: pool, Log: env.Log}.Routes,
		Close:   pool.Close,
	}, nil
}
