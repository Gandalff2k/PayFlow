package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/acs"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/disputes"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/erasures"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/payments/httpapi"
	"github.com/Gandalff2k/PayFlow/internal/payments/renewals"
	"github.com/Gandalff2k/PayFlow/internal/payments/risk"
	"github.com/Gandalff2k/PayFlow/internal/payments/vault"
	platform "github.com/Gandalff2k/PayFlow/internal/platform/app"
	"github.com/Gandalff2k/PayFlow/internal/platform/config"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/keyring"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
	"github.com/Gandalff2k/PayFlow/migrations"
)

const renewalBackoff = 500 * time.Millisecond

func main() {
	if len(os.Args) > 1 {
		if cmd, ok := commands[os.Args[1]]; ok {
			if err := cmd(context.Background(), os.Args[2:]); err != nil {
				os.Exit(1) // already logged
			}
			return
		}
	}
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
	customers                 *app.Customers
	snapshotEvery             int
	guard                     app.GuardConfig
	apiConns, workerConns     int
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
	s.customers, err = customersFromEnv()
	collect(err)
	s.snapshotEvery, err = config.Int("PAYMENTS_SNAPSHOT_EVERY", 0)
	collect(err)
	s.guard.Breakers = config.String("BANK_BREAKERS", "on") != "off"
	s.guard.Window, err = config.Duration("BREAKER_WINDOW", 10*time.Second)
	collect(err)
	minCalls, err := config.Int("BREAKER_MIN_CALLS", 10)
	collect(err)
	s.guard.MinCalls = uint32(max(minCalls, 1)) //nolint:gosec // clamped to at least 1
	rate, err := strconv.ParseFloat(config.String("BREAKER_FAILURE_RATE", "0.5"), 64)
	collect(err)
	s.guard.FailureRate = rate
	s.guard.OpenFor, err = config.Duration("BREAKER_OPEN_FOR", 10*time.Second)
	collect(err)
	s.guard.MaxInFlight, err = config.Int("BANK_MAX_IN_FLIGHT", 64)
	collect(err)
	s.apiConns, err = config.Int("DB_MAX_CONNS", 20)
	collect(err)
	s.workerConns, err = config.Int("DB_WORKER_MAX_CONNS", 8)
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

func customersFromEnv() (*app.Customers, error) {
	keys, err1 := config.Required("PII_KEYS")
	active, err2 := config.Required("PII_ACTIVE_KEY")
	subject, err3 := config.Required("PII_SUBJECT_KEY")
	if err := errors.Join(err1, err2, err3); err != nil {
		return nil, err
	}
	master, err := keyring.Parse(keys, active)
	if err != nil {
		return nil, fmt.Errorf("PII_KEYS: %w", err)
	}
	subjectKey, err := keyring.DecodeKey(subject)
	if err != nil {
		return nil, fmt.Errorf("PII_SUBJECT_KEY: %w", err)
	}
	return app.NewCustomers(master, subjectKey), nil
}

// withMaxConns sets pgxpool's pool size in the connection string.
func withMaxConns(databaseURL string, n int) string {
	sep := "?"
	if strings.Contains(databaseURL, "?") {
		sep = "&"
	}
	return databaseURL + sep + "pool_max_conns=" + strconv.Itoa(n)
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
	// Two pools: a backlog of background work (recovery after an outage, a burst of renewals)
	// cannot take the connections merchant requests need, and the reverse.
	pool, err := db.Connect(ctx, withMaxConns(cfg.databaseURL, cfg.apiConns))
	if err != nil {
		return platform.Components{}, err
	}
	workerPool, err := db.Connect(ctx, withMaxConns(cfg.databaseURL, cfg.workerConns))
	if err != nil {
		pool.Close()
		return platform.Components{}, err
	}
	db.RegisterPoolMetrics(env.Registry, "api", pool)
	db.RegisterPoolMetrics(env.Registry, "worker", workerPool)
	closePools := func() {
		workerPool.Close()
		pool.Close()
	}
	producer, err := kafka.NewProducer(cfg.kafkaBrokers)
	if err != nil {
		closePools()
		return platform.Components{}, err
	}

	antifraud, err := risk.Dial(cfg.antifraudAddr)
	if err != nil {
		producer.Close()
		closePools()
		return platform.Components{}, err
	}
	banks := map[string]app.Bank{}
	env.Registry.MustRegister(eventstore.Upcasts)
	var bankNames []string
	for name, c := range bank.NewClients(cfg.banks, cfg.bankTimeout, env.Registry) {
		banks[name] = c
		bankNames = append(bankNames, name)
	}
	appCfg := app.Config{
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
		Customers:        cfg.customers,
		SnapshotEvery:    cfg.snapshotEvery,
		Guard:            app.NewGuard(cfg.guard, bankNames, env.Registry),
	}
	cards := vault.New(cfg.vaultURL, cfg.vaultAPIKey)
	// The two services share the breakers; their own metrics are told apart by pool.
	svc := app.NewService(pool, banks, antifraud, cards, appCfg, env.Log,
		prometheus.WrapRegistererWith(prometheus.Labels{"pool": "api"}, env.Registry))
	workerSvc := app.NewService(workerPool, banks, antifraud, cards, appCfg, env.Log,
		prometheus.WrapRegistererWith(prometheus.Labels{"pool": "worker"}, env.Registry))
	recovery := workerSvc.NewRecovery(cfg.recovery, env.Log, env.Registry)
	authSweep := workerSvc.NewAuthSweep(cfg.authSweep, env.Log, env.Registry)
	api := httpapi.New(svc, env.Log, env.Registry)
	relay := outbox.NewRelay(workerPool, producer, cfg.relay, env.Log, env.Registry)
	renewalConsumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: cfg.kafkaBrokers,
		Group:   renewals.Name,
		Topics:  map[string]string{contracts.TopicBillingEvents: contracts.TopicBillingEvents + ".dlq." + renewals.Name},
		// A charge that failed after its first transaction answers 409 until its idempotency
		// lease runs out; retrying past the lease resumes it instead of dead-lettering it.
		MaxAttempts:    kafka.AttemptsToOutlast(cfg.lease, renewalBackoff),
		BaseBackoff:    renewalBackoff,
		HandlerTimeout: cfg.budget + 10*time.Second,
	}, renewals.Handler{Payments: workerSvc}.Handle, env.Log, env.Registry)
	if err != nil {
		_ = antifraud.Close()
		producer.Close()
		closePools()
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
	}, disputes.Handler{Payments: workerSvc}.Handle, env.Log, env.Registry)
	if err != nil {
		_ = antifraud.Close()
		producer.Close()
		closePools()
		return platform.Components{}, err
	}

	erasureConsumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:        cfg.kafkaBrokers,
		Group:          erasures.Name,
		Topics:         map[string]string{contracts.TopicCustomersEvents: contracts.TopicCustomersEvents + ".dlq." + erasures.Name},
		MaxAttempts:    5,
		BaseBackoff:    200 * time.Millisecond,
		HandlerTimeout: 10 * time.Second,
	}, erasures.Handler{Payments: workerSvc}.Handle, env.Log, env.Registry)
	if err != nil {
		_ = antifraud.Close()
		producer.Close()
		closePools()
		return platform.Components{}, err
	}

	return platform.Components{
		Checks: []httpx.Check{db.Check(pool)},
		Workers: []platform.Worker{
			{Name: "outbox-relay", Run: relay.Run},
			{Name: "renewals-consumer", Run: renewalConsumer.Run},
			{Name: "disputes-consumer", Run: disputeConsumer.Run},
			{Name: "erasures-consumer", Run: erasureConsumer.Run},
			{Name: "bank-recovery", Run: recovery.Run},
			{Name: "auth-sweep", Run: authSweep.Run},
		},
		Routes: api.Routes,
		Close: func() {
			_ = antifraud.Close()
			producer.Close()
			closePools()
		},
	}, nil
}
