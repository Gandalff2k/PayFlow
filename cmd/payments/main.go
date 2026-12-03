package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/acs"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/disputes"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/httpapi"
	"github.com/Gandalff2k/PayFlow/internal/payments/renewals"
	"github.com/Gandalff2k/PayFlow/internal/payments/risk"
	"github.com/Gandalff2k/PayFlow/internal/payments/vault"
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
	databaseURL, kafkaBrokers string
	banks                     []bank.Endpoint
	routes                    bank.Routes
	bankTimeout, budget       time.Duration
	lease                     time.Duration
	inquiries                 []time.Duration
	feeBPS, feeFixed          int
	relay                     outbox.RelayConfig
	antifraudAddr             string
	riskTimeout               time.Duration
	vaultURL, vaultAPIKey     string
	vaultTimeout              time.Duration
	recovery                  app.RecoveryConfig
	acsURL                    string
	acsTimeout                time.Duration
	authSweep                 app.AuthSweepConfig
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
	banks, err := config.Required("BANKS")
	collect(err)
	if err == nil {
		s.banks, err = bank.ParseEndpoints(banks)
		collect(err)
	}
	if err == nil {
		s.routes, err = bank.ParseRoutes(config.String("BANK_ROUTES", ""), s.banks)
		collect(err)
	}
	s.bankTimeout, err = config.Duration("BANK_TIMEOUT", 3*time.Second)
	collect(err)
	s.budget, err = config.Duration("PAYMENT_BUDGET", 5*time.Second)
	collect(err)
	s.inquiries, err = config.Durations("INQUIRY_SCHEDULE", []time.Duration{5 * time.Second, 10 * time.Second, 30 * time.Second, time.Minute, 5 * time.Minute})
	collect(err)
	s.recovery.BatchSize = 50
	s.recovery.PollInterval, err = config.Duration("RECOVERY_POLL_INTERVAL", 500*time.Millisecond)
	collect(err)
	s.recovery.Lease, err = config.Duration("RECOVERY_LEASE", 30*time.Second)
	collect(err)
	s.lease, err = config.Duration("IDEMPOTENCY_LEASE", 15*time.Second)
	collect(err)
	s.feeBPS, err = config.Int("FEE_BPS", 290)
	collect(err)
	s.feeFixed, err = config.Int("FEE_FIXED_MINOR", 30)
	collect(err)
	s.relay, err = outbox.RelayConfigFromEnv()
	collect(err)
	s.antifraudAddr, err = config.Required("ANTIFRAUD_ADDR")
	collect(err)
	s.riskTimeout, err = config.Duration("ANTIFRAUD_TIMEOUT", 50*time.Millisecond)
	collect(err)
	s.vaultURL, err = config.Required("VAULT_URL")
	collect(err)
	s.vaultAPIKey, err = config.Required("VAULT_API_KEY")
	collect(err)
	s.acsURL = config.String("ACS_URL", "")
	s.acsTimeout, err = config.Duration("ACS_TIMEOUT", time.Second)
	collect(err)
	s.authSweep.BatchSize = 50
	s.authSweep.PollInterval, err = config.Duration("AUTH_SWEEP_INTERVAL", time.Second)
	collect(err)
	s.authSweep.Lease, err = config.Duration("AUTH_CHECK_LEASE", 30*time.Second)
	collect(err)
	s.authSweep.RetryAfter = 5 * time.Second
	s.authSweep.MaxTries = 5
	s.vaultTimeout, err = config.Duration("VAULT_TIMEOUT", 200*time.Millisecond)
	collect(err)
	if len(errs) > 0 {
		return s, fmt.Errorf("config: %w", errors.Join(errs...))
	}
	switch {
	case s.lease <= s.budget:
		return s, fmt.Errorf("config: IDEMPOTENCY_LEASE (%s) must exceed PAYMENT_BUDGET (%s)", s.lease, s.budget)
	case s.recovery.Lease <= s.bankTimeout:
		return s, fmt.Errorf("config: RECOVERY_LEASE (%s) must exceed BANK_TIMEOUT (%s)", s.recovery.Lease, s.bankTimeout)
	case len(s.inquiries) == 0:
		return s, errors.New("config: INQUIRY_SCHEDULE needs at least one delay")
	}
	return s, nil
}

// authenticator is nil without ACS_URL: a payment asked to authenticate is then declined
// authentication_unavailable.
func authenticator(url string, timeout time.Duration) app.Authenticator {
	if url == "" {
		return nil
	}
	return acs.New(url, timeout)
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

	antifraud, err := risk.Dial(cfg.antifraudAddr)
	if err != nil {
		producer.Close()
		pool.Close()
		return platform.Components{}, err
	}
	banks := map[string]app.Bank{}
	for name, c := range bank.NewClients(cfg.banks, cfg.bankTimeout, env.Registry) {
		banks[name] = c
	}
	svc := app.NewService(pool, banks, antifraud, vault.New(cfg.vaultURL, cfg.vaultAPIKey), app.Config{
		Routes:           cfg.routes,
		Pricing:          domain.Pricing{BPS: int64(cfg.feeBPS), FixedMinor: int64(cfg.feeFixed)},
		IdempotencyLease: cfg.lease,
		PaymentBudget:    cfg.budget,
		InquirySchedule:  cfg.inquiries,
		RiskTimeout:      cfg.riskTimeout,
		VaultTimeout:     cfg.vaultTimeout,
		FailClosed:       config.Set("ANTIFRAUD_FAIL_CLOSED_MERCHANTS"),
		NoFailover:       config.Set("FAILOVER_DISABLED_MERCHANTS"),
		ACS:              authenticator(cfg.acsURL, cfg.acsTimeout),
		ACSTimeout:       cfg.acsTimeout,
	}, env.Log, env.Registry)
	recovery := svc.NewRecovery(cfg.recovery, env.Log, env.Registry)
	authSweep := svc.NewAuthSweep(cfg.authSweep, env.Log, env.Registry)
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
		HandlerTimeout: cfg.budget + 10*time.Second,
	}, renewals.Handler{Payments: svc}.Handle, env.Log, env.Registry)
	if err != nil {
		_ = antifraud.Close()
		producer.Close()
		pool.Close()
		return platform.Components{}, err
	}
	disputeConsumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: cfg.kafkaBrokers,
		Group:   disputes.Name,
		Topics:  map[string]string{contracts.TopicDisputesEvents: contracts.TopicDisputesEvents + ".dlq." + disputes.Name},
		// A dispute.opened parked in the DLQ lets a refund of a charged-back payment through, so
		// a transient failure (a database blip, a version conflict) is retried for over a minute.
		MaxAttempts:    kafka.AttemptsToOutlast(time.Minute, 200*time.Millisecond),
		BaseBackoff:    200 * time.Millisecond,
		HandlerTimeout: 10 * time.Second,
	}, disputes.Handler{Payments: svc}.Handle, env.Log, env.Registry)
	if err != nil {
		_ = antifraud.Close()
		producer.Close()
		pool.Close()
		return platform.Components{}, err
	}

	return platform.Components{
		Checks: []httpx.Check{db.Check(pool)},
		Workers: []platform.Worker{
			{Name: "outbox-relay", Run: relay.Run},
			{Name: "renewals-consumer", Run: renewalConsumer.Run},
			{Name: "disputes-consumer", Run: disputeConsumer.Run},
			{Name: "bank-recovery", Run: recovery.Run},
			{Name: "auth-sweep", Run: authSweep.Run},
		},
		Routes: api.Routes,
		Close: func() {
			_ = antifraud.Close()
			producer.Close()
			pool.Close()
		},
	}, nil
}
