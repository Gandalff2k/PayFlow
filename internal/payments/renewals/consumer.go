// Package renewals turns billing.renewal_due into merchant-initiated payments.
package renewals

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
)

const Name = "payments"

var errStillRunning = errors.New("renewal charge still running")

type Charger interface {
	Charge(ctx context.Context, req app.ChargeRequest) (app.Response, error)
}

type Handler struct {
	Payments Charger
}

// IdempotencyKey is the renewal's dedup: a redelivered renewal_due replays the stored response
// instead of charging again, so this consumer needs no inbox.
func IdempotencyKey(r contracts.RenewalDue) string {
	return fmt.Sprintf("renewal:%s:%d:%d", r.SubscriptionID, r.Period, r.Attempt)
}

func (h Handler) Handle(ctx context.Context, rec *kgo.Record) (kafka.Outcome, error) {
	var env contracts.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		return "", kafka.Permanent(fmt.Errorf("envelope: %w", err))
	}
	if env.SchemaVersion > contracts.SchemaVersion {
		return "", kafka.Permanent(fmt.Errorf("%s schema_version %d not supported", env.Type, env.SchemaVersion))
	}
	if env.Type != contracts.TypeRenewalDue {
		return kafka.Ignored, nil
	}
	var due contracts.RenewalDue
	if err := json.Unmarshal(env.Data, &due); err != nil {
		return "", kafka.Permanent(fmt.Errorf("%s data: %w", env.Type, err))
	}

	resp, err := h.Payments.Charge(ctx, app.ChargeRequest{
		MerchantID:     due.MerchantID,
		IdempotencyKey: IdempotencyKey(due),
		Amount:         due.Amount,
		CardToken:      due.CardToken,
		Description:    fmt.Sprintf("subscription %s, period %d", due.SubscriptionID, due.Period),
		Initiator:      domain.InitiatorMerchant,
		SubscriptionID: &due.SubscriptionID,
		RenewalID:      &due.RenewalID,
	})
	if err != nil {
		return "", err
	}
	switch {
	case resp.Outcome == app.OutcomeReplay:
		return kafka.Duplicate, nil
	case resp.Status == http.StatusCreated, resp.Status == http.StatusAccepted:
		return kafka.Applied, nil
	case resp.Status == http.StatusConflict:
		return "", errStillRunning
	default:
		return "", kafka.Permanent(fmt.Errorf("renewal charge refused: %d %s", resp.Status, resp.Body))
	}
}
