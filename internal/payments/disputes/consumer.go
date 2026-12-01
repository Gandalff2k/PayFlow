// Package disputes records chargebacks from disputes.events in the payment, so refunds respect them.
package disputes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const Name = "payments-disputes"

type Recorder interface {
	RecordDispute(ctx context.Context, paymentID uuid.UUID, cmd domain.RecordDispute) error
}

type Handler struct {
	Payments Recorder
}

// Handle needs no inbox: RecordDispute is idempotent per dispute id in the domain itself.
func (h Handler) Handle(ctx context.Context, rec *kgo.Record) (kafka.Outcome, error) {
	var env contracts.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		return "", kafka.Permanent(fmt.Errorf("envelope: %w", err))
	}
	if env.SchemaVersion > contracts.SchemaVersion {
		return "", kafka.Permanent(fmt.Errorf("%s schema_version %d not supported", env.Type, env.SchemaVersion))
	}
	var (
		payment uuid.UUID
		cmd     domain.RecordDispute
	)
	switch env.Type {
	case contracts.TypeDisputeOpened:
		var e contracts.DisputeOpened
		if err := json.Unmarshal(env.Data, &e); err != nil {
			return "", kafka.Permanent(fmt.Errorf("%s data: %w", env.Type, err))
		}
		payment, cmd = e.PaymentID, record(e.DisputeID, e.Amount, domain.DisputeOpen)
	case contracts.TypeDisputeWon:
		var e contracts.DisputeWon
		if err := json.Unmarshal(env.Data, &e); err != nil {
			return "", kafka.Permanent(fmt.Errorf("%s data: %w", env.Type, err))
		}
		payment, cmd = e.PaymentID, record(e.DisputeID, e.Amount, domain.DisputeWon)
	case contracts.TypeDisputeLost:
		var e contracts.DisputeLost
		if err := json.Unmarshal(env.Data, &e); err != nil {
			return "", kafka.Permanent(fmt.Errorf("%s data: %w", env.Type, err))
		}
		payment, cmd = e.PaymentID, record(e.DisputeID, e.Amount, domain.DisputeLost)
	default:
		return kafka.Ignored, nil
	}
	err := h.Payments.RecordDispute(ctx, payment, cmd)
	switch {
	case errors.Is(err, app.ErrUnknownPayment):
		return kafka.Ignored, nil
	case errors.Is(err, domain.ErrInvalidTransition), errors.Is(err, domain.ErrInvalidAmount):
		return "", kafka.Permanent(err)
	case err != nil:
		return "", err
	}
	return kafka.Applied, nil
}

func record(id uuid.UUID, amount money.Amount, outcome domain.DisputeStatus) domain.RecordDispute {
	return domain.RecordDispute{DisputeID: id, Amount: amount, Outcome: outcome}
}
