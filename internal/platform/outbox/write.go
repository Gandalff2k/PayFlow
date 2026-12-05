package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/platform/tracing"
)

type Message struct {
	Topic   string
	Key     string
	Payload []byte
	Headers map[string]string
}

// Write must run in the transaction that makes the state change the messages announce.
func Write(ctx context.Context, tx pgx.Tx, msgs ...Message) error {
	if len(msgs) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, m := range msgs {
		// The trace that wrote the event travels with it, so the consumer's span joins that trace.
		headers, err := json.Marshal(tracing.Inject(ctx, m.Headers))
		if err != nil {
			return fmt.Errorf("encode outbox headers: %w", err)
		}
		batch.Queue(`INSERT INTO outbox (topic, key, payload, headers) VALUES ($1, $2, $3, $4)`,
			m.Topic, m.Key, m.Payload, headers)
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("write outbox: %w", err)
	}
	return nil
}
