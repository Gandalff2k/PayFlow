package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Gandalff2k/PayFlow/internal/antifraud"
	"github.com/Gandalff2k/PayFlow/internal/contracts"
	antifraudv1 "github.com/Gandalff2k/PayFlow/internal/gen/antifraud/v1"
	platform "github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/grpcx"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
	"github.com/Gandalff2k/PayFlow/migrations"
)

func main() {
	platform.Main(platform.Options{Name: "antifraud", Init: initAntifraud}, migrations.Antifraud())
}

func initAntifraud(ctx context.Context, env platform.Env) (platform.Components, error) {
	databaseURL, err1 := config.Required("DATABASE_URL")
	redisURL, err2 := config.Required("REDIS_URL")
	poll, err3 := config.Duration("ANTIFRAUD_RULES_POLL", 500*time.Millisecond)
	minShadow, err4 := config.Int("ANTIFRAUD_SHADOW_MIN_CHECKS", 10000)
	linkTTL, err5 := config.Duration("ANTIFRAUD_LINK_TTL", 720*time.Hour)
	brokers, err6 := config.Required("KAFKA_BROKERS")
	fanout, err8 := config.Int("ANTIFRAUD_LINK_FANOUT", 50)
	grpcAddr := config.String("GRPC_ADDR", ":9090")
	threeDS, err7 := antifraud.ParseThreeDSPolicy(config.String("ANTIFRAUD_3DS_POLICY", ""))
	relayCfg, err9 := outbox.RelayConfigFromEnv()
	if err := errors.Join(err1, err2, err3, err4, err5, err6, err7, err8, err9); err != nil {
		return platform.Components{}, fmt.Errorf("config: %w", err)
	}
	redisOpts, err := redis.ParseURL(redisURL)
	if err != nil {
		return platform.Components{}, fmt.Errorf("config: REDIS_URL: %w", err)
	}
	pool, err := db.Connect(ctx, databaseURL)
	if err != nil {
		return platform.Components{}, err
	}
	rdb := redis.NewClient(redisOpts)

	store := antifraud.NewStore(pool)
	signals := antifraud.NewRedisSignals(rdb, linkTTL, fanout)
	rules := antifraud.NewRules(store, signals, poll, env.Log, env.Registry)
	if err = rules.Load(ctx); err != nil {
		_ = rdb.Close()
		pool.Close()
		return platform.Components{}, fmt.Errorf("load rules: %w", err)
	}
	svc := antifraud.NewService(store, rules, signals, threeDS, env.Registry)
	declines, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:        brokers,
		Group:          antifraud.DeclinesConsumer,
		Topics:         map[string]string{contracts.TopicPaymentsEvents: contracts.TopicPaymentsEvents + ".dlq." + antifraud.DeclinesConsumer},
		MaxAttempts:    5,
		BaseBackoff:    200 * time.Millisecond,
		HandlerTimeout: 10 * time.Second,
	}, antifraud.NewDeclineCounter(store, signals, svc, env.Registry).Handle, env.Log, env.Registry)
	if err != nil {
		_ = rdb.Close()
		pool.Close()
		return platform.Components{}, err
	}
	disputes, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:        brokers,
		Group:          antifraud.DisputesConsumer,
		Topics:         map[string]string{contracts.TopicDisputesEvents: contracts.TopicDisputesEvents + ".dlq." + antifraud.DisputesConsumer},
		MaxAttempts:    5,
		BaseBackoff:    200 * time.Millisecond,
		HandlerTimeout: 10 * time.Second,
	}, antifraud.NewDisputeLearner(store, env.Log, env.Registry).Handle, env.Log, env.Registry)
	if err != nil {
		_ = rdb.Close()
		pool.Close()
		return platform.Components{}, err
	}
	erasures, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:        brokers,
		Group:          antifraud.ErasuresConsumer,
		Topics:         map[string]string{contracts.TopicCustomersEvents: contracts.TopicCustomersEvents + ".dlq." + antifraud.ErasuresConsumer},
		MaxAttempts:    5,
		BaseBackoff:    200 * time.Millisecond,
		HandlerTimeout: 10 * time.Second,
	}, antifraud.NewEraser(store, rdb, env.Registry).Handle, env.Log, env.Registry)
	if err != nil {
		_ = rdb.Close()
		pool.Close()
		return platform.Components{}, err
	}
	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		_ = rdb.Close()
		pool.Close()
		return platform.Components{}, err
	}
	relay := outbox.NewRelay(pool, producer, relayCfg, env.Log, env.Registry)
	srv := grpcx.NewServer(env.Log, env.Registry)
	antifraudv1.RegisterAntifraudServiceServer(srv, antifraud.NewGRPCServer(svc, env.Log))

	return platform.Components{
		Checks: []httpx.Check{
			db.Check(pool),
			{Name: "redis", Fn: func(ctx context.Context) error { return rdb.Ping(ctx).Err() }},
		},
		Workers: []platform.Worker{
			{Name: "grpc", Run: func(ctx context.Context) error { return grpcx.Serve(ctx, srv, grpcAddr) }},
			{Name: "disputes-consumer", Run: disputes.Run},
			{Name: "declines-consumer", Run: declines.Run},
			{Name: "rules-reload", Run: rules.Run},
			{Name: "erasures-consumer", Run: erasures.Run},
			{Name: "outbox-relay", Run: relay.Run},
		},
		Routes: antifraud.NewHTTPHandler(store, int64(minShadow), env.Log).Routes,
		Close: func() {
			producer.Close()
			_ = rdb.Close()
			pool.Close()
		},
	}, nil
}
