package webhooks

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/inbox"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
)

const ConsumerName = "webhooks"

// MerchantEvent is the body merchants receive: the internal envelope fields stay inside.
type MerchantEvent struct {
	ID        uuid.UUID       `json:"id"`
	Type      string          `json:"type"`
	CreatedAt time.Time       `json:"created_at"`
	Data      json.RawMessage `json:"data"`
}

func merchantFacing(eventType string) bool {
	switch eventType {
	case contracts.TypePaymentCaptured, contracts.TypePaymentDeclined, contracts.TypePaymentRefunded,
		contracts.TypeDisputeOpened, contracts.TypeDisputeWon, contracts.TypeDisputeLost,
		contracts.TypePayoutCompleted, contracts.TypePayoutFailed:
		return true
	default:
		return strings.HasPrefix(eventType, "subscription.")
	}
}

type Fanout struct {
	Pool *pgxpool.Pool
}

// Handle creates one pending delivery per endpoint of the event's merchant, in the inbox
// transaction; (endpoint_id, event_id) is unique, so redeliveries create nothing.
func (f Fanout) Handle(ctx context.Context, rec *kgo.Record) (kafka.Outcome, error) {
	var env contracts.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		return "", kafka.Permanent(fmt.Errorf("envelope: %w", err))
	}
	if env.SchemaVersion > contracts.SchemaVersion {
		return "", kafka.Permanent(fmt.Errorf("%s schema_version %d not supported", env.Type, env.SchemaVersion))
	}
	if !merchantFacing(env.Type) {
		return kafka.Ignored, nil
	}
	var owner struct {
		MerchantID string `json:"merchant_id"`
	}
	if err := json.Unmarshal(env.Data, &owner); err != nil || owner.MerchantID == "" {
		return "", kafka.Permanent(fmt.Errorf("%s without merchant_id", env.Type))
	}
	body, err := json.Marshal(MerchantEvent{ID: env.EventID, Type: env.Type, CreatedAt: env.OccurredAt, Data: env.Data})
	if err != nil {
		return "", kafka.Permanent(err)
	}

	outcome := kafka.Applied
	err = db.InTx(ctx, f.Pool, func(tx pgx.Tx) error {
		dup, seenErr := inbox.Seen(ctx, tx, ConsumerName, env.EventID)
		if seenErr != nil || dup {
			outcome = kafka.Duplicate
			return seenErr
		}
		_, insertErr := tx.Exec(ctx, `
			INSERT INTO deliveries (id, endpoint_id, merchant_id, event_id, event_type, payload, status, next_attempt_at)
			SELECT gen_random_uuid(), e.id, e.merchant_id, $2, $3, $4, 'pending', now()
			FROM endpoints e WHERE e.merchant_id = $1
			ON CONFLICT (endpoint_id, event_id) DO NOTHING`,
			owner.MerchantID, env.EventID, env.Type, body)
		return insertErr
	})
	if err != nil {
		return "", fmt.Errorf("fan out %s: %w", env.EventID, err)
	}
	return outcome, nil
}
