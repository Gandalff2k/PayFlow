package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
)

// resolveCard detokenizes once per request. declineCode is set when the payment cannot go on:
// the token is unknown (card_not_found) or vault gave no card (vault_unavailable). Every vault
// failure declines soft, also a rejected key or a vault error: those are faults on our side, and
// billing must be able to retry the renewal once they are fixed. They differ in the metric and
// the log. err is set only when the request itself was cancelled: then nothing is declined and
// the idempotency key stays in progress.
func (s *Service) resolveCard(ctx context.Context, token string) (c card.Card, declineCode string, err error) {
	callCtx, cancel := context.WithTimeout(ctx, s.cfg.VaultTimeout)
	defer cancel()
	start := time.Now()
	c, err = s.cards.Detokenize(callCtx, token)
	s.vaultDuration.Observe(time.Since(start).Seconds())
	switch {
	case err == nil:
		s.vaultCalls.WithLabelValues("ok").Inc()
		return c, "", nil
	case ctx.Err() != nil:
		s.vaultCalls.WithLabelValues("canceled").Inc()
		return card.Card{}, "", fmt.Errorf("detokenize: %w", ctx.Err())
	case errors.Is(err, card.ErrNotFound):
		s.vaultCalls.WithLabelValues("not_found").Inc()
		return card.Card{}, domain.CodeCardNotFound, nil
	case errors.Is(err, card.ErrRejected):
		s.vaultCalls.WithLabelValues("rejected").Inc()
		s.log.ErrorContext(ctx, "vault rejected payments' key: VAULT_API_KEY is not in vault's VAULT_CALLERS")
	case errors.Is(err, card.ErrVaultFailed):
		s.vaultCalls.WithLabelValues("error").Inc()
		s.log.ErrorContext(ctx, "vault failed to detokenize", slog.Any("error", err))
	default:
		s.vaultCalls.WithLabelValues("unavailable").Inc()
		s.log.WarnContext(ctx, "vault did not answer", slog.Any("error", err))
	}
	return card.Card{}, domain.CodeVaultUnavailable, nil
}
