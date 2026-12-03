package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
)

// commands are one-shot operations run as `payments <command>` next to the service, like migrate.
var commands = map[string]func(ctx context.Context, args []string) error{
	"rebuild-views": rebuildViews,
	"seal-legacy":   sealLegacy,
}

var errDiffers = errors.New("views differ from the event store")

func rebuildViews(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("rebuild-views", flag.ContinueOnError)
	check := fs.Bool("check", false, "report differences, write nothing")
	batch := fs.Int("batch", 500, "streams per page")
	if err := fs.Parse(args); err != nil {
		return err
	}
	return oneShot(ctx, "rebuild-views", func(ctx context.Context, env oneShotEnv) error {
		stats, err := app.RebuildViews(ctx, env.pool, *check, *batch, env.log, prometheus.NewRegistry())
		if err != nil {
			return err
		}
		env.log.InfoContext(ctx, "rebuild done", slog.Bool("check", *check), slog.Int("streams", stats.Streams),
			slog.Int("updated", stats.Updated), slog.Int("unchanged", stats.Unchanged), slog.Int("differs", stats.Differ),
			slog.Int("failed", stats.Failed))
		if stats.Differ > 0 || stats.Failed > 0 {
			return fmt.Errorf("%w: %d differ, %d failed", errDiffers, stats.Differ, stats.Failed)
		}
		return nil
	})
}

func sealLegacy(ctx context.Context, _ []string) error {
	return oneShot(ctx, "seal-legacy", func(ctx context.Context, env oneShotEnv) error {
		customers, err := customersFromEnv()
		if err != nil {
			return err
		}
		_, err = app.SealLegacy(ctx, env.pool, customers, env.log)
		return err
	})
}

type oneShotEnv struct {
	pool *pgxpool.Pool
	log  *slog.Logger
}

func oneShot(ctx context.Context, name string, run func(context.Context, oneShotEnv) error) error {
	log, err := logging.New("payments", config.String("LOG_LEVEL", "info"), os.Stdout)
	if err != nil {
		return fmt.Errorf("logging: %w", err)
	}
	url, err := config.Required("DATABASE_URL")
	if err == nil {
		pool, connErr := db.Connect(ctx, url)
		if connErr != nil {
			err = connErr
		} else {
			defer pool.Close()
			err = run(ctx, oneShotEnv{pool: pool, log: log})
		}
	}
	if err != nil {
		log.Error(name+" failed", slog.Any("error", err))
	}
	return err
}
