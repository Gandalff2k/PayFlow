package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The head-of-key rule (ADR 0005): a row is claimable only while no older row with the same key
// is unpublished. Event N+1 of an aggregate becomes visible only after N was acked by Kafka and
// marked in a committed transaction, so every replica can relay at once and the first delivery
// of each aggregate's events is still in order. A batch holds at most one row per key.
const claimSQL = `
	SELECT id, topic, key, payload, headers
	FROM outbox o
	WHERE o.published_at IS NULL
	  AND NOT EXISTS (SELECT 1 FROM outbox p
	                  WHERE p.key = o.key AND p.published_at IS NULL AND p.id < o.id)
	ORDER BY o.id
	LIMIT $1
	FOR UPDATE SKIP LOCKED`

const (
	maxBackoff  = 5 * time.Second
	markTimeout = 5 * time.Second
)

type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

type RelayConfig struct {
	PollInterval   time.Duration
	BatchSize      int
	PublishTimeout time.Duration
}

type Relay struct {
	pool     *pgxpool.Pool
	producer Producer
	cfg      RelayConfig
	log      *slog.Logger

	published prometheus.Counter
	errors    prometheus.Counter
	lag       prometheus.Gauge

	// afterProduce lets tests cut the relay off between the Kafka ack and the mark.
	afterProduce func(ctx context.Context, tx pgx.Tx)
}

func NewRelay(pool *pgxpool.Pool, producer Producer, cfg RelayConfig, log *slog.Logger, reg prometheus.Registerer) *Relay {
	r := &Relay{
		pool: pool, producer: producer, cfg: cfg, log: log,
		published: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_published_total", Help: "Outbox rows published to Kafka.",
		}),
		errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_relay_errors_total", Help: "Relay rounds that failed or published only part of a batch.",
		}),
		lag: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "outbox_oldest_unpublished_seconds", Help: "Age of the oldest unpublished outbox row.",
		}),
	}
	reg.MustRegister(r.published, r.errors, r.lag)
	return r
}

func (r *Relay) Run(ctx context.Context) error {
	wait := r.cfg.PollInterval
	for {
		n, err := r.round(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		switch {
		case err != nil:
			r.errors.Inc()
			r.log.WarnContext(ctx, "outbox relay round failed", slog.Any("error", err), slog.Duration("retry_in", wait))
			wait = min(max(wait*2, r.cfg.PollInterval), maxBackoff)
		case n == r.cfg.BatchSize:
			wait = 0 // more rows are waiting
		default:
			wait = r.cfg.PollInterval
		}
		if wait == 0 {
			continue
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

type row struct {
	id      int64
	topic   string
	key     string
	payload []byte
	headers map[string]string
}

func (r *Relay) round(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	rows, err := r.claim(ctx, tx)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		if err := tx.Commit(ctx); err != nil {
			return 0, fmt.Errorf("commit empty round: %w", err)
		}
		r.updateLag(ctx)
		return 0, nil
	}

	ids := make(map[*kgo.Record]int64, len(rows))
	records := make([]*kgo.Record, 0, len(rows))
	for _, row := range rows {
		rec := &kgo.Record{Topic: row.topic, Key: []byte(row.key), Value: row.payload}
		for k, v := range row.headers {
			rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
		ids[rec] = row.id
		records = append(records, rec)
	}

	produceCtx, cancel := context.WithTimeout(ctx, r.cfg.PublishTimeout)
	results := r.producer.ProduceSync(produceCtx, records...)
	cancel()

	acked := make([]int64, 0, len(results))
	var failed []error
	for _, res := range results {
		if res.Err != nil {
			failed = append(failed, res.Err)
			continue
		}
		acked = append(acked, ids[res.Record])
	}

	// What Kafka acked is marked even during shutdown; otherwise it would be published again.
	markCtx, cancelMark := context.WithTimeout(context.WithoutCancel(ctx), markTimeout)
	defer cancelMark()
	if r.afterProduce != nil {
		r.afterProduce(markCtx, tx)
	}
	if len(acked) > 0 {
		if _, err := tx.Exec(markCtx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, acked); err != nil {
			return 0, fmt.Errorf("mark published: %w", err)
		}
	}
	if err := tx.Commit(markCtx); err != nil {
		return 0, fmt.Errorf("commit published: %w", err)
	}
	r.published.Add(float64(len(acked)))
	r.updateLag(ctx)

	if len(failed) > 0 {
		return len(rows), fmt.Errorf("%d of %d records not published: %w", len(failed), len(rows), errors.Join(failed...))
	}
	return len(rows), nil
}

func (r *Relay) claim(ctx context.Context, tx pgx.Tx) ([]row, error) {
	rs, err := tx.Query(ctx, claimSQL, r.cfg.BatchSize)
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	defer rs.Close()
	var out []row
	for rs.Next() {
		var (
			x       row
			headers []byte
		)
		if err := rs.Scan(&x.id, &x.topic, &x.key, &x.payload, &headers); err != nil {
			return nil, fmt.Errorf("scan outbox row: %w", err)
		}
		if err := json.Unmarshal(headers, &x.headers); err != nil {
			return nil, fmt.Errorf("outbox row %d headers: %w", x.id, err)
		}
		out = append(out, x)
	}
	if err := rs.Err(); err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	return out, nil
}

func (r *Relay) updateLag(ctx context.Context) {
	var oldest *time.Time
	err := r.pool.QueryRow(ctx, `
		SELECT min(created_at) FROM (
			SELECT created_at FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 1
		) head`).Scan(&oldest)
	switch {
	case err != nil:
		return
	case oldest == nil:
		r.lag.Set(0)
	default:
		r.lag.Set(time.Since(*oldest).Seconds())
	}
}
