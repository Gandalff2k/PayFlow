package eventstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
)

var ErrVersionConflict = errors.New("stream version conflict")

// Upcasts counts events read at an old schema version: when it stays at zero, the old version's
// upcaster is no longer needed by live data.
var Upcasts = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "payments_event_upcasts_total", Help: "Events read at an older schema version, by type and stored version.",
}, []string{"type", "from"})

type Metadata struct {
	CorrelationID string `json:"correlation_id"`
	CausationID   string `json:"causation_id,omitempty"`
	MerchantID    string `json:"merchant_id"`
}

type Record struct {
	StreamID uuid.UUID
	Version  int
	EventID  uuid.UUID
	Type     string
	// SchemaVersion is the payload's version as stored; Event is always the current one.
	SchemaVersion int
	Event         domain.Event
	Payload       json.RawMessage
	Metadata      Metadata
	RecordedAt    time.Time
}

func Load(ctx context.Context, q db.Querier, streamID uuid.UUID) ([]Record, error) {
	return LoadAfter(ctx, q, streamID, 0)
}

// LoadAfter reads the events with a version above after, in order.
func LoadAfter(ctx context.Context, q db.Querier, streamID uuid.UUID, after int) ([]Record, error) {
	rows, err := q.Query(ctx, `
		SELECT version, event_id, type, schema_version, payload, metadata, recorded_at
		FROM events WHERE stream_id = $1 AND version > $2 ORDER BY version`, streamID, after)
	if err != nil {
		return nil, fmt.Errorf("load stream %s: %w", streamID, err)
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		r := Record{StreamID: streamID}
		var meta []byte
		if err = rows.Scan(&r.Version, &r.EventID, &r.Type, &r.SchemaVersion, &r.Payload, &meta, &r.RecordedAt); err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}
		r.RecordedAt = r.RecordedAt.UTC()
		if err = json.Unmarshal(meta, &r.Metadata); err != nil {
			return nil, fmt.Errorf("event %s metadata: %w", r.EventID, err)
		}
		var upcasted int
		if r.Event, upcasted, err = domain.Decode(r.Type, r.SchemaVersion, r.Payload); err != nil {
			return nil, fmt.Errorf("event %s: %w", r.EventID, err)
		}
		if upcasted > 0 {
			Upcasts.WithLabelValues(r.Type, strconv.Itoa(r.SchemaVersion)).Inc()
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load stream %s: %w", streamID, err)
	}
	return out, nil
}

func Events(records []Record) []domain.Event {
	out := make([]domain.Event, len(records))
	for i, r := range records {
		out[i] = r.Event
	}
	return out
}

// Append writes events as versions expectedVersion+1… . A writer that loaded the same version
// and committed first wins; this one gets ErrVersionConflict from the primary key.
func Append(ctx context.Context, tx pgx.Tx, streamID uuid.UUID, expectedVersion int, events []domain.Event, meta Metadata) ([]Record, error) {
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return nil, fmt.Errorf("encode metadata: %w", err)
	}
	records := make([]Record, 0, len(events))
	batch := &pgx.Batch{}
	for i, e := range events {
		typ, payload, err := domain.Encode(e)
		if err != nil {
			return nil, err
		}
		id, err := uuid.NewV7()
		if err != nil {
			return nil, fmt.Errorf("event id: %w", err)
		}
		r := Record{
			StreamID: streamID, Version: expectedVersion + i + 1, EventID: id, Type: typ, SchemaVersion: domain.SchemaVersion(typ),
			Event: e, Payload: payload, Metadata: meta,
		}
		records = append(records, r)
		batch.Queue(`
			INSERT INTO events (stream_id, version, event_id, type, schema_version, payload, metadata)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			RETURNING recorded_at`,
			streamID, r.Version, id, typ, r.SchemaVersion, payload, metaJSON,
		).QueryRow(func(row pgx.Row) error { return row.Scan(&records[i].RecordedAt) })
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		if db.IsUniqueViolation(err, "events_pkey") {
			return nil, fmt.Errorf("%w: stream %s at version %d", ErrVersionConflict, streamID, expectedVersion)
		}
		return nil, fmt.Errorf("append to %s: %w", streamID, err)
	}
	for i := range records {
		records[i].RecordedAt = records[i].RecordedAt.UTC()
	}
	return records, nil
}
