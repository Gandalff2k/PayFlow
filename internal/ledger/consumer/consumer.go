package consumer

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/ledger/posting"
	"github.com/Gandalff2k/PayFlow/internal/ledger/store"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/inbox"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
)

const (
	Name                   = "ledger"
	supportedSchemaVersion = 1
)

type Handler struct {
	Pool *pgxpool.Pool
}

func (h Handler) Handle(ctx context.Context, rec *kgo.Record) (kafka.Outcome, error) {
	var env contracts.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		return "", kafka.Permanent(fmt.Errorf("envelope: %w", err))
	}
	if env.SchemaVersion > supportedSchemaVersion {
		return "", kafka.Permanent(fmt.Errorf("%s schema_version %d not supported", env.Type, env.SchemaVersion))
	}
	p, relevant, err := postingFor(env)
	if err != nil {
		return "", kafka.Permanent(err)
	}
	if !relevant {
		return kafka.Ignored, nil
	}

	outcome := kafka.Applied
	err = db.InTx(ctx, h.Pool, func(tx pgx.Tx) error {
		dup, seenErr := inbox.Seen(ctx, tx, Name, env.EventID)
		if seenErr != nil || dup {
			outcome = kafka.Duplicate
			return seenErr
		}
		return store.Insert(ctx, tx, p)
	})
	if err != nil {
		return "", err
	}
	return outcome, nil
}

func postingFor(env contracts.Envelope) (posting.Posting, bool, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return posting.Posting{}, false, fmt.Errorf("posting id: %w", err)
	}
	switch env.Type {
	case contracts.TypePaymentCaptured:
		var e contracts.PaymentCaptured
		if err := json.Unmarshal(env.Data, &e); err != nil {
			return posting.Posting{}, false, fmt.Errorf("%s data: %w", env.Type, err)
		}
		p, err := posting.Captured(id, env.EventID, e)
		return p, true, err
	case contracts.TypePaymentRefunded:
		var e contracts.PaymentRefunded
		if err := json.Unmarshal(env.Data, &e); err != nil {
			return posting.Posting{}, false, fmt.Errorf("%s data: %w", env.Type, err)
		}
		p, err := posting.Refunded(id, env.EventID, e)
		return p, true, err
	default:
		return posting.Posting{}, false, nil
	}
}
