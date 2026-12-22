package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

// ACS challenge statuses.
const (
	ChallengePending       = "pending"
	ChallengeAuthenticated = "authenticated"
	ChallengeFailed        = "failed"
	ChallengeExpired       = "expired"
)

// Authenticator is the issuer's 3DS access control server.
type Authenticator interface {
	Create(ctx context.Context, c card.Card, amount money.Amount, merchantID string) (domain.Challenge, error)
	Status(ctx context.Context, challengeID string) (string, error)
}

// newChallenge returns nil when the ACS could not create one; the payment is then declined
// authentication_unavailable rather than charged without the authentication it was asked for.
func (s *Service) newChallenge(ctx context.Context, c card.Card, amount money.Amount, merchantID, reason string) *domain.Challenge {
	if s.cfg.ACS == nil {
		s.threeDS.WithLabelValues(reason, "unavailable").Inc()
		return nil
	}
	callCtx, cancel := context.WithTimeout(ctx, s.cfg.ACSTimeout)
	defer cancel()
	ch, err := s.cfg.ACS.Create(callCtx, c, amount, merchantID)
	if err != nil {
		s.log.WarnContext(ctx, "3DS challenge not created", slog.String("reason", reason), slog.Any("error", err))
		s.threeDS.WithLabelValues(reason, "unavailable").Inc()
		return nil
	}
	s.threeDS.WithLabelValues(reason, "started").Inc()
	return &ch
}

// Confirm is called once the customer is back from the challenge. The result is read from the
// ACS, never taken from the caller. A payment that already moved on is returned as it is.
func (s *Service) Confirm(ctx context.Context, merchantID string, id uuid.UUID) (Response, error) {
	logging.SetCorrelationID(ctx, id.String())
	snap, err := s.load(ctx, s.pool, id)
	if err != nil {
		return Response{}, err
	}
	if !snap.payment.Exists() || snap.payment.MerchantID != merchantID {
		return ErrorResponse(http.StatusNotFound, "payment_not_found", "payment not found", nil), nil
	}
	if snap.payment.Status != domain.StatusRequiresAction {
		return renderCharge(snap), nil
	}
	status, err := s.challengeStatus(ctx, snap.payment.Authentication.ID)
	if err != nil {
		// The customer may confirm again; the deadline sweep settles it otherwise.
		s.log.WarnContext(ctx, "3DS result not available", slog.Any("error", err))
		return renderCharge(snap), nil
	}
	if status == ChallengePending {
		return renderCharge(snap), nil
	}
	return s.settleAuthentication(ctx, snap, status)
}

func (s *Service) challengeStatus(ctx context.Context, challengeID string) (string, error) {
	if s.cfg.ACS == nil {
		return "", errors.New("no ACS configured")
	}
	callCtx, cancel := context.WithTimeout(ctx, s.cfg.ACSTimeout)
	defer cancel()
	status, err := s.cfg.ACS.Status(callCtx, challengeID)
	if err != nil {
		return "", fmt.Errorf("challenge %s: %w", challengeID, err)
	}
	return status, nil
}

// settleAuthentication records the challenge's result and, after a pass, charges. Confirm and the
// sweep can both get here; the event store lets one of them record it, and the other returns
// what the first one did.
func (s *Service) settleAuthentication(ctx context.Context, snap snapshot, acsStatus string) (Response, error) {
	p := snap.payment
	result := domain.AuthAbandoned
	switch acsStatus {
	case ChallengeAuthenticated:
		result = domain.AuthAuthenticated
	case ChallengeFailed:
		result = domain.AuthFailed
	}
	attemptID, err := uuid.NewV7()
	if err != nil {
		return Response{}, fmt.Errorf("attempt id: %w", err)
	}
	// The issuer, not the acquirer, asked for the challenge, so any bank may charge with it:
	// prefer one this payment has not tried, else start over from the first.
	bankName, ok := s.nextBank(p.Amount.Currency, p.TriedBanks())
	if !ok {
		bankName, ok = s.nextBank(p.Amount.Currency, nil)
	}
	if !ok {
		// Every bank is skipped: the attempt goes to the first one, is refused by its breaker
		// without a call, and the payment is declined.
		bankName, _ = s.cfg.Routes.Next(p.Amount.Currency, nil)
	}
	cmd := domain.CompleteAuthentication{
		ChallengeID: p.Authentication.ID, Result: result, Next: domain.NextAttempt{AttemptID: attemptID, Bank: bankName},
	}
	var next snapshot
	err = db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		var txErr error
		next, txErr = s.applyCommand(ctx, tx, p.ID, func(domain.Payment) domain.Command { return cmd })
		return txErr
	})
	if errors.Is(err, domain.ErrInvalidTransition) || errors.Is(err, eventstore.ErrVersionConflict) {
		current, loadErr := s.load(ctx, s.pool, p.ID)
		return renderCharge(current), loadErr
	}
	if err != nil {
		return Response{}, err
	}
	s.threeDS.WithLabelValues(p.Authentication.Reason, result).Inc()
	s.threeDSDuration.Observe(next.chargeStart.Sub(next.authStartedAt).Seconds())
	if result != domain.AuthAuthenticated {
		return renderCharge(next), nil
	}
	return s.continueCharge(ctx, p.MerchantID, "", next, nil, false)
}

type AuthSweepConfig struct {
	PollInterval time.Duration
	BatchSize    int
	// Lease must exceed an ACS call plus the charge that may follow it.
	Lease time.Duration
	// RetryAfter is how long a payment waits when the ACS did not answer.
	RetryAfter time.Duration
	// MaxTries is how many times the sweep asks the ACS before it gives up and declines the
	// payment authentication_abandoned, so an ACS outage cannot leave it in requires_action.
	MaxTries int
}

// AuthSweep settles payments whose challenge ran out without a confirm: it asks the ACS once
// more, charges if the customer passed, and declines otherwise. An ACS that does not answer is
// asked again, up to MaxTries times.
type AuthSweep struct {
	svc    *Service
	cfg    AuthSweepConfig
	log    *slog.Logger
	oldest prometheus.Gauge
}

func (s *Service) NewAuthSweep(cfg AuthSweepConfig, log *slog.Logger, reg prometheus.Registerer) *AuthSweep {
	a := &AuthSweep{svc: s, cfg: cfg, log: log, oldest: prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "payments_auth_checks_oldest_seconds", Help: "How long the oldest due 3DS deadline has waited.",
	})}
	reg.MustRegister(a.oldest)
	return a
}

func (a *AuthSweep) Run(ctx context.Context) error {
	for {
		due, err := a.claim(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			a.log.WarnContext(ctx, "claim auth checks failed", slog.Any("error", err))
		}
		var wg sync.WaitGroup
		for _, c := range due {
			wg.Go(func() { a.work(context.WithoutCancel(ctx), c) })
		}
		wg.Wait()
		if len(due) == a.cfg.BatchSize {
			continue
		}
		var secs float64
		if a.svc.pool.QueryRow(ctx, `SELECT coalesce(extract(epoch FROM now() - min(due_at)), 0)::float8 FROM auth_checks WHERE due_at <= now()`).Scan(&secs) == nil {
			a.oldest.Set(secs)
		}
		t := time.NewTimer(a.cfg.PollInterval)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

type authCheck struct {
	PaymentID uuid.UUID
	// Claims counts this claim too.
	Claims int
}

func (a *AuthSweep) claim(ctx context.Context) ([]authCheck, error) {
	rows, err := a.svc.pool.Query(ctx, `
		WITH due AS (
			SELECT payment_id FROM auth_checks
			WHERE due_at <= now() AND (locked_until IS NULL OR locked_until < now())
			ORDER BY due_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE auth_checks c SET locked_until = now() + $2 * interval '1 millisecond', claims = c.claims + 1
		FROM due WHERE c.payment_id = due.payment_id
		RETURNING c.payment_id, c.claims`, a.cfg.BatchSize, a.cfg.Lease.Milliseconds())
	if err != nil {
		return nil, fmt.Errorf("claim auth checks: %w", err)
	}
	due, err := pgx.CollectRows(rows, pgx.RowToStructByPos[authCheck])
	if err != nil {
		return nil, fmt.Errorf("claim auth checks: %w", err)
	}
	return due, nil
}

func (a *AuthSweep) work(ctx context.Context, c authCheck) {
	id := c.PaymentID
	ctx = logging.WithCorrelationID(ctx, id.String())
	snap, err := a.svc.load(ctx, a.svc.pool, id)
	if err != nil {
		a.log.WarnContext(ctx, "auth sweep: load payment", slog.Any("error", err))
		return
	}
	if snap.payment.Status != domain.StatusRequiresAction {
		// Settled while this row waited; the settling transaction already deleted it.
		return
	}
	status, err := a.svc.challengeStatus(ctx, snap.payment.Authentication.ID)
	switch {
	case err == nil:
	case c.Claims < a.cfg.MaxTries:
		a.log.WarnContext(ctx, "auth sweep: ACS did not answer", slog.Int("tries", c.Claims), slog.Any("error", err))
		if _, uerr := a.svc.pool.Exec(ctx, `
			UPDATE auth_checks SET due_at = now() + $2 * interval '1 millisecond', locked_until = NULL WHERE payment_id = $1`,
			id, a.cfg.RetryAfter.Milliseconds()); uerr != nil {
			a.log.WarnContext(ctx, "auth sweep: reschedule", slog.Any("error", uerr))
		}
		return
	default:
		a.log.WarnContext(ctx, "auth sweep: ACS did not answer; declining", slog.Int("tries", c.Claims), slog.Any("error", err))
	}
	// Past the deadline a challenge still pending was left by the customer, and so was one whose
	// result the ACS never gave: settleAuthentication treats any status but a pass or a fail as
	// abandoned.
	if _, err = a.svc.settleAuthentication(ctx, snap, status); err != nil {
		a.log.WarnContext(ctx, "auth sweep: settle", slog.Any("error", err))
	}
}
