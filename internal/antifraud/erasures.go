package antifraud

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
)

const ErasuresConsumer = "antifraud-erasures"

// forget removes an entity from the link graph (its own set, and its membership in the sets of
// everything it was linked to) and deletes its velocity counters.
var forget = redis.NewScript(`
for _, node in ipairs(cjson.decode(ARGV[1])) do
  local k = 'af:l:' .. node
  for _, m in ipairs(redis.call('SMEMBERS', k)) do
    redis.call('SREM', 'af:l:' .. m, node)
  end
  redis.call('DEL', k)
end
for _, k in ipairs(cjson.decode(ARGV[2])) do
  redis.call('DEL', k)
end
return 0
`)

// Eraser deletes antifraud's copies of an erased customer's email, IP and device: the decision
// rows keep the decision, the score and the card token, and lose the person. The blocklist is not
// touched: an entity blocked for fraud stays blocked after an erasure request.
type Eraser struct {
	store   *Store
	rdb     *redis.Client
	applied prometheus.Counter
}

func NewEraser(store *Store, rdb *redis.Client, reg prometheus.Registerer) *Eraser {
	e := &Eraser{store: store, rdb: rdb, applied: prometheus.NewCounter(prometheus.CounterOpts{
		Name: "antifraud_erasures_applied_total", Help: "customer.erased events applied.",
	})}
	reg.MustRegister(e.applied)
	return e
}

func (e *Eraser) Handle(ctx context.Context, rec *kgo.Record) (kafka.Outcome, error) {
	var env contracts.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		return "", kafka.Permanent(fmt.Errorf("envelope: %w", err))
	}
	if env.SchemaVersion > contracts.SchemaVersion {
		return "", kafka.Permanent(fmt.Errorf("%s schema_version %d not supported", env.Type, env.SchemaVersion))
	}
	if env.Type != contracts.TypeCustomerErased {
		return kafka.Ignored, nil
	}
	var erased contracts.CustomerErased
	if err := json.Unmarshal(env.Data, &erased); err != nil {
		return "", kafka.Permanent(fmt.Errorf("%s data: %w", env.Type, err))
	}
	if err := e.Erase(ctx, erased); err != nil {
		return "", err
	}
	e.applied.Inc()
	return kafka.Applied, nil
}

// Erase clears Redis before the rows: the rows say which values to clear, so a redelivery after a
// Redis failure still finds them.
func (e *Eraser) Erase(ctx context.Context, erased contracts.CustomerErased) error {
	values, err := e.store.customerValues(ctx, erased.PaymentIDs)
	if err != nil {
		return err
	}
	nodes, keys := []string{}, []string{}
	for _, v := range values {
		if v.kind != EntityIP {
			nodes = append(nodes, v.kind+":"+v.value)
		}
		for _, count := range []string{CountDistinctCards, CountAttempts, CountDeclines} {
			keys = append(keys, velocityKey(v.kind, count, v.value))
		}
	}
	nodesJSON, err := json.Marshal(nodes)
	if err != nil {
		return err
	}
	keysJSON, err := json.Marshal(keys)
	if err != nil {
		return err
	}
	if err = forget.Run(ctx, e.rdb, nil, string(nodesJSON), string(keysJSON)).Err(); err != nil {
		return fmt.Errorf("forget in redis: %w", err)
	}
	return db.InTx(ctx, e.store.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE decisions SET email = NULL, ip = NULL, device_id = NULL
			WHERE payment_id = ANY($1) AND (email IS NOT NULL OR ip IS NOT NULL OR device_id IS NOT NULL)`, erased.PaymentIDs)
		if err != nil {
			return fmt.Errorf("erase decisions: %w", err)
		}
		msg, err := contracts.Encode(contracts.Event{
			Topic: contracts.TopicCustomersEvents, Type: contracts.TypeCustomerErasureApplied,
			AggregateID: erased.ErasureID, AggregateSeq: 2, OccurredAt: time.Now(), Producer: "antifraud",
			Data: contracts.CustomerErasureApplied{
				ErasureID: erased.ErasureID, MerchantID: erased.MerchantID, Service: "antifraud", Decisions: int(tag.RowsAffected()),
			},
		})
		if err != nil {
			return err
		}
		return outbox.Write(ctx, tx, outbox.Message{Topic: msg.Topic, Key: msg.Key, Payload: msg.Payload, Headers: msg.Headers})
	})
}

type entityValue struct {
	kind, value string
}

func (s *Store) customerValues(ctx context.Context, paymentIDs []uuid.UUID) ([]entityValue, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT kind, value FROM decisions,
			LATERAL (VALUES ('email', email), ('ip', ip), ('device', device_id)) AS v(kind, value)
		WHERE payment_id = ANY($1) AND value IS NOT NULL`, paymentIDs)
	if err != nil {
		return nil, fmt.Errorf("customer values: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (entityValue, error) {
		var v entityValue
		err := row.Scan(&v.kind, &v.value)
		return v, err
	})
}
