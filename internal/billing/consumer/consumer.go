package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/billing/app"
	"github.com/Gandalff2k/PayFlow/internal/billing/domain"
	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/inbox"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
)

const Name = "billing"

type Handler struct {
	Pool    *pgxpool.Pool
	Billing *app.Service
}

func (h Handler) Handle(ctx context.Context, rec *kgo.Record) (kafka.Outcome, error) {
	var env contracts.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		return "", kafka.Permanent(fmt.Errorf("envelope: %w", err))
	}
	if env.SchemaVersion > contracts.SchemaVersion {
		return "", kafka.Permanent(fmt.Errorf("%s schema_version %d not supported", env.Type, env.SchemaVersion))
	}
	if env.Type == contracts.TypeDisputeLost {
		return h.disputeLost(ctx, env)
	}
	renewalID, outcome, relevant, err := outcomeOf(env)
	if err != nil {
		return "", kafka.Permanent(err)
	}
	if !relevant {
		return kafka.Ignored, nil
	}

	result := kafka.Applied
	err = db.InTx(ctx, h.Pool, func(tx pgx.Tx) error {
		dup, seenErr := inbox.Seen(ctx, tx, Name, env.EventID)
		if seenErr != nil || dup {
			result = kafka.Duplicate
			return seenErr
		}
		return h.Billing.ApplyOutcome(ctx, tx, renewalID, outcome, env.OccurredAt, env.EventID.String())
	})
	if errors.Is(err, app.ErrUnknownRenewal) {
		// Renewal rows are written with renewal_due itself, so an unknown id is not ours.
		return kafka.Ignored, nil
	}
	if err != nil {
		return "", err
	}
	return result, nil
}

func (h Handler) disputeLost(ctx context.Context, env contracts.Envelope) (kafka.Outcome, error) {
	var lost contracts.DisputeLost
	if err := json.Unmarshal(env.Data, &lost); err != nil {
		return "", kafka.Permanent(fmt.Errorf("%s data: %w", env.Type, err))
	}
	if lost.SubscriptionID == nil {
		return kafka.Ignored, nil
	}
	result := kafka.Applied
	err := db.InTx(ctx, h.Pool, func(tx pgx.Tx) error {
		dup, err := inbox.Seen(ctx, tx, Name, env.EventID)
		if err != nil || dup {
			result = kafka.Duplicate
			return err
		}
		return h.Billing.CancelForDispute(ctx, tx, *lost.SubscriptionID, env.EventID.String())
	})
	if err != nil {
		return "", err
	}
	return result, nil
}

func outcomeOf(env contracts.Envelope) (uuid.UUID, domain.Outcome, bool, error) {
	switch env.Type {
	case contracts.TypePaymentCaptured:
		var e contracts.PaymentCaptured
		if err := json.Unmarshal(env.Data, &e); err != nil {
			return uuid.Nil, domain.Outcome{}, false, fmt.Errorf("%s data: %w", env.Type, err)
		}
		if e.RenewalID == nil {
			return uuid.Nil, domain.Outcome{}, false, nil
		}
		return *e.RenewalID, domain.Outcome{PaymentID: e.PaymentID, Captured: true}, true, nil
	case contracts.TypePaymentDeclined:
		var e contracts.PaymentDeclined
		if err := json.Unmarshal(env.Data, &e); err != nil {
			return uuid.Nil, domain.Outcome{}, false, fmt.Errorf("%s data: %w", env.Type, err)
		}
		if e.RenewalID == nil {
			return uuid.Nil, domain.Outcome{}, false, nil
		}
		return *e.RenewalID, domain.Outcome{PaymentID: e.PaymentID, Decline: e.Decline}, true, nil
	default:
		return uuid.Nil, domain.Outcome{}, false, nil
	}
}
