package webhooks

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/webhooksig"
)

type DispatcherConfig struct {
	PollInterval time.Duration
	BatchSize    int
	// Lease must exceed Timeout: a delivery whose lease ran out is claimed again, possibly while
	// the first call is still running.
	Lease   time.Duration
	Timeout time.Duration
	// Retries holds the delay before attempt 2, 3, …; after the last one the delivery fails.
	Retries []time.Duration
}

// Dispatcher sends deliveries. A claim is committed before the HTTP call, so no transaction or
// row lock is held while a merchant's server is slow; a crash after the call lets the lease
// expire and the delivery is sent again (at-least-once, merchants dedup by event id).
type Dispatcher struct {
	pool   *pgxpool.Pool
	cfg    DispatcherConfig
	client *http.Client
	log    *slog.Logger
	now    func() time.Time

	results  *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

func NewDispatcher(pool *pgxpool.Pool, cfg DispatcherConfig, log *slog.Logger, reg prometheus.Registerer) *Dispatcher {
	d := &Dispatcher{
		pool: pool, cfg: cfg, log: log, now: time.Now,
		client: &http.Client{Timeout: cfg.Timeout},
		results: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "webhook_deliveries_total", Help: "Delivery attempts by result.",
		}, []string{"result"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "webhook_delivery_duration_seconds", Help: "Webhook call duration by response class.",
			Buckets: prometheus.DefBuckets,
		}, []string{"code_class"}),
	}
	reg.MustRegister(d.results, d.duration)
	return d
}

type claimed struct {
	id      uuid.UUID
	eventID uuid.UUID
	payload []byte
	attempt int
	url     string
	secret  string
}

func (d *Dispatcher) Run(ctx context.Context) error {
	for {
		batch, err := d.claim(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			d.log.WarnContext(ctx, "claim deliveries failed", slog.Any("error", err))
		}
		var wg sync.WaitGroup
		for _, c := range batch {
			// Detached: a delivery in flight at shutdown still records its result.
			wg.Go(func() { d.deliver(context.WithoutCancel(ctx), c) })
		}
		wg.Wait()
		if len(batch) == d.cfg.BatchSize {
			continue
		}
		t := time.NewTimer(d.cfg.PollInterval)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func (d *Dispatcher) claim(ctx context.Context) ([]claimed, error) {
	rows, err := d.pool.Query(ctx, `
		WITH due AS (
			SELECT id FROM deliveries
			WHERE status = 'pending' AND next_attempt_at <= now() AND (locked_until IS NULL OR locked_until < now())
			ORDER BY next_attempt_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE deliveries d
		SET locked_until = now() + $2 * interval '1 millisecond', attempts = d.attempts + 1, updated_at = now()
		FROM due, endpoints e
		WHERE d.id = due.id AND e.id = d.endpoint_id
		RETURNING d.id, d.event_id, d.payload, d.attempts, e.url, e.secret`,
		d.cfg.BatchSize, d.cfg.Lease.Milliseconds())
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	defer rows.Close()
	var out []claimed
	for rows.Next() {
		var c claimed
		if err := rows.Scan(&c.id, &c.eventID, &c.payload, &c.attempt, &c.url, &c.secret); err != nil {
			return nil, fmt.Errorf("scan delivery: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (d *Dispatcher) deliver(ctx context.Context, c claimed) {
	start := d.now()
	status, callErr := d.call(ctx, c)
	elapsed := time.Since(start)
	d.duration.WithLabelValues(codeClass(status, callErr)).Observe(elapsed.Seconds())

	delivered := callErr == nil && status >= 200 && status < 300
	next, retry := time.Time{}, false
	if !delivered && c.attempt <= len(d.cfg.Retries) {
		next, retry = d.now().Add(d.cfg.Retries[c.attempt-1]), true
	}
	newStatus, result := "failed", "failed"
	switch {
	case delivered:
		newStatus, result = "delivered", "delivered"
	case retry:
		newStatus, result = "pending", "retry"
	}

	var httpStatus *int
	if callErr == nil {
		httpStatus = &status
	}
	var errText *string
	if callErr != nil {
		s := callErr.Error()
		errText = &s
	}
	recordCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := d.pool.Begin(recordCtx)
	if err == nil {
		defer func() { _ = tx.Rollback(recordCtx) }()
		_, err = tx.Exec(recordCtx, `
			INSERT INTO delivery_attempts (delivery_id, attempt, http_status, error, duration_ms)
			VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`,
			c.id, c.attempt, httpStatus, errText, elapsed.Milliseconds())
	}
	if err == nil {
		_, err = tx.Exec(recordCtx, `
			UPDATE deliveries SET status = $2, next_attempt_at = coalesce($3, next_attempt_at), locked_until = NULL, updated_at = now()
			WHERE id = $1 AND attempts = $4`,
			c.id, newStatus, nullableTime(next, retry), c.attempt)
	}
	if err == nil {
		err = tx.Commit(recordCtx)
	}
	if err != nil {
		d.log.ErrorContext(ctx, "record delivery attempt failed; the lease will expire and it is sent again",
			slog.String("delivery_id", c.id.String()), slog.Any("error", err))
		return
	}
	d.results.WithLabelValues(result).Inc()
}

func (d *Dispatcher) call(ctx context.Context, c claimed) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, d.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(c.payload))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(webhooksig.EventIDHeader, c.eventID.String())
	req.Header.Set(webhooksig.Header, webhooksig.Sign(c.secret, d.now(), c.payload))
	resp, err := d.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	return resp.StatusCode, nil
}

func codeClass(status int, err error) string {
	if err != nil {
		return "error"
	}
	return fmt.Sprintf("%dxx", status/100)
}

func nullableTime(t time.Time, ok bool) *time.Time {
	if !ok {
		return nil
	}
	return &t
}
