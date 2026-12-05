package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type RiskRequest struct {
	PaymentID  uuid.UUID
	MerchantID string
	Amount     money.Amount
	CardToken  string
	// CardFingerprint is vault's: one card tokenized twice has one fingerprint and two tokens.
	CardFingerprint string
	Initiator       domain.Initiator
	Customer        domain.Customer
}

// RiskChecker is antifraud's Check. It must be idempotent per payment id: a takeover asks again.
type RiskChecker interface {
	Check(ctx context.Context, req RiskRequest) (domain.Risk, error)
}

var errRiskOpen = errors.New("antifraud breaker open")

// assessRisk always returns a decision: antifraud's, or the merchant's fail policy when antifraud
// did not answer within RiskTimeout.
func (s *Service) assessRisk(ctx context.Context, req RiskRequest) domain.Risk {
	policy := "open"
	if s.cfg.FailClosed[req.MerchantID] {
		policy = "closed"
	}
	var (
		risk domain.Risk
		err  = errRiskOpen
	)
	if done, ok := s.cfg.Guard.AcquireRisk(ctx); ok {
		guarded(done, func() bool {
			checkCtx, cancel := context.WithTimeout(ctx, s.cfg.RiskTimeout)
			defer cancel()
			start := time.Now()
			risk, err = s.risk.Check(checkCtx, req)
			s.riskDuration.Observe(time.Since(start).Seconds())
			return err != nil
		})
	}
	if err != nil {
		s.log.WarnContext(ctx, "antifraud did not answer; applying the merchant's fail policy",
			slog.String("policy", policy), slog.Any("error", err))
		risk = domain.Risk{Decision: domain.RiskApprove, Unavailable: true}
		if policy == "closed" {
			risk.Decision = domain.RiskDecline
		}
		s.riskChecks.WithLabelValues(string(risk.Decision), "unavailable", policy).Inc()
		return risk
	}
	s.riskChecks.WithLabelValues(string(risk.Decision), "ok", policy).Inc()
	return risk
}
