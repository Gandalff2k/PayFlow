package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/httpapi"
	"github.com/Gandalff2k/PayFlow/internal/payments/renewals"
	platform "github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
	"github.com/Gandalff2k/PayFlow/migrations"
)

const renewalBackoff = 500 * time.Millisecond

func main() {
	platform.Main(platform.Options{Name: "payments", Init: initPayments}, migrations.Payments())
}

type settings struct {
	databaseURL, kafkaBrokers, bankURL, bankName string
	bankTimeout, lease                           time.Duration
	feeBPS, feeFixed                             int
	relay                                        outbox.RelayConfig
}

func loadSettings() (settings, error) {
	var (
		s    settings
		errs []error
		err  error
	)
	collect := func(e error) {
		if e != nil {
			errs = append(errs, e)
		}
	}
	s.databaseURL, err = config.Required("DATABASE_URL")
	collect(err)
	s.kafkaBrokers, err = config.Required("KAFKA_BROKERS")
	collect(err)
	s.bankURL, err = config.Required("BANK_URL")
	collect(err)
	s.bankName = config.String("BANK_NAME", "bank_a")
	s.bankTimeout, err = config.Duration("BANK_TIMEOUT", 3*time.Second)
	collect(err)
	s.lease, err = config.Duration("IDEMPOTENCY_LEASE", 15*time.Second)
	collect(err)
	s.feeBPS, err = config.Int("FEE_BPS", 290)
	collect(err)
	s.feeFixed, err = config.Int("FEE_FIXED_MINOR", 30)
	collect(err)
	s.relay, err = outbox.RelayConfigFromEnv()
	collect(err)
	if len(errs) > 0 {
		return s, fmt.Errorf("config: %w", errors.Join(errs...))
	}
	if s.lease <= s.bankTimeout {
		return s, fmt.Errorf("config: IDEMPOTENCY_LEASE (%s) must exceed BANK_TIMEOUT (%s)", s.lease, s.bankTimeout)
	}
	return s, nil
}

func initPayments(ctx context.Context, env platform.Env) (platform.Components, error) {
	cfg, err := loadSettings()
	if err != nil {
		return platform.Components{}, err
	}
	pool, err := db.Connect(ctx, cfg.databaseURL)
	if err != nil {
		return platform.Components{}, err
	}
	producer, err := kafka.NewProducer(cfg.kafkaBrokers)
	if err != nil {
		pool.Close()
		return platform.Components{}, err
	}

	svc := app.NewService(pool, bank.NewClient(cfg.bankURL, cfg.bankTimeout, env.Registry), app.Config{
		BankName:         cfg.bankName,
		Pricing:          domain.Pricing{BPS: int64(cfg.feeBPS), FixedMinor: int64(cfg.feeFixed)},
		IdempotencyLease: cfg.lease,
	})
	api := httpapi.New(svc, env.Log, env.Registry)
	relay := outbox.NewRelay(pool, producer, cfg.relay, env.Log, env.Registry)
	renewalConsumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: cfg.kafkaBrokers,
		Group:   renewals.Name,
		Topics:  map[string]string{contracts.TopicBillingEvents: contracts.TopicBillingEvents + ".dlq." + renewals.Name},
		// A charge that failed after its first transaction answers 409 until its idempotency
		// lease runs out; retrying past the lease resumes it instead of dead-lettering it.
		MaxAttempts:    kafka.AttemptsToOutlast(cfg.lease, renewalBackoff),
		BaseBackoff:    renewalBackoff,
		HandlerTimeout: cfg.bankTimeout + 10*time.Second,
	}, renewals.Handler{Payments: svc}.Handle, env.Log, env.Registry)
	if err != nil {
		producer.Close()
		pool.Close()
		return platform.Components{}, err
	}

	return platform.Components{
		Checks: []httpx.Check{db.Check(pool)},
		Workers: []platform.Worker{
			{Name: "outbox-relay", Run: relay.Run},
			{Name: "renewals-consumer", Run: renewalConsumer.Run},
		},
		Routes: api.Routes,
		Close: func() {
			producer.Close()
			pool.Close()
		},
	}, nil
}
