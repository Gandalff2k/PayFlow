package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Gandalff2k/PayFlow/internal/antifraud"
	antifraudv1 "github.com/Gandalff2k/PayFlow/internal/gen/antifraud/v1"
	platform "github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/grpcx"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/migrations"
)

func main() {
	platform.Main(platform.Options{Name: "antifraud", Init: initAntifraud}, migrations.Antifraud())
}

func initAntifraud(ctx context.Context, env platform.Env) (platform.Components, error) {
	databaseURL, err1 := config.Required("DATABASE_URL")
	redisURL, err2 := config.Required("REDIS_URL")
	window, err3 := config.Duration("VELOCITY_WINDOW", 10*time.Minute)
	deviceCards, err4 := config.Int("DEVICE_CARD_LIMIT", 3)
	ipCards, err5 := config.Int("IP_CARD_LIMIT", 5)
	grpcAddr := config.String("GRPC_ADDR", ":9090")
	if err := errors.Join(err1, err2, err3, err4, err5); err != nil {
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
	svc := antifraud.NewService(store, antifraud.NewVelocity(rdb, window),
		antifraud.Limits{Window: window, DeviceCards: deviceCards, IPCards: ipCards}, env.Registry)
	srv := grpcx.NewServer(env.Log, env.Registry)
	antifraudv1.RegisterAntifraudServiceServer(srv, antifraud.NewGRPCServer(svc, env.Log))

	return platform.Components{
		Checks: []httpx.Check{
			db.Check(pool),
			{Name: "redis", Fn: func(ctx context.Context) error { return rdb.Ping(ctx).Err() }},
		},
		Workers: []platform.Worker{{Name: "grpc", Run: func(ctx context.Context) error { return grpcx.Serve(ctx, srv, grpcAddr) }}},
		Routes:  antifraud.NewHTTPHandler(store, env.Log).Routes,
		Close: func() {
			_ = rdb.Close()
			pool.Close()
		},
	}, nil
}
