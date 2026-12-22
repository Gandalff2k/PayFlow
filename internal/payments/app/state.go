package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
)

// snapshotSchema is the version of storedState. Bump it whenever domain.Payment or storedState
// changes shape: a stored snapshot of another version is ignored and the stream is replayed.
const snapshotSchema = 1

type storedState struct {
	Payment       domain.Payment          `json:"payment"`
	CreatedAt     time.Time               `json:"created_at"`
	UpdatedAt     time.Time               `json:"updated_at"`
	ChargeStart   time.Time               `json:"charge_start"`
	AuthStartedAt time.Time               `json:"auth_started_at"`
	RefundCreated map[uuid.UUID]time.Time `json:"refund_created"`
	RefundUpdated map[uuid.UUID]time.Time `json:"refund_updated"`
}

// load is the state for a write: from the stored snapshot plus the events after it when
// snapshots are on, from the whole stream otherwise. Its records are not the whole stream, so it
// must not render a timeline (Get uses loadSnapshot).
func (s *Service) load(ctx context.Context, q db.Querier, id uuid.UUID) (snapshot, error) {
	start := time.Now()
	if s.cfg.SnapshotEvery <= 0 {
		snap, err := loadSnapshot(ctx, q, id)
		s.observeLoad(start, len(snap.records), false)
		return snap, err
	}
	base, found, err := readSnapshot(ctx, q, id)
	if err != nil {
		return snapshot{}, err
	}
	records, err := eventstore.LoadAfter(ctx, q, id, base.payment.Version)
	if err != nil {
		return snapshot{}, err
	}
	s.observeLoad(start, len(records), found)
	return base.extend(records), nil
}

func (s *Service) observeLoad(start time.Time, events int, fromSnapshot bool) {
	s.loadEvents.Observe(float64(events))
	s.loadDuration.WithLabelValues(fmt.Sprint(fromSnapshot)).Observe(time.Since(start).Seconds())
}

func readSnapshot(ctx context.Context, q db.Querier, id uuid.UUID) (snapshot, bool, error) {
	empty := newSnapshot(nil)
	var raw []byte
	err := q.QueryRow(ctx, `SELECT state FROM snapshots WHERE stream_id = $1 AND schema_version = $2`, id, snapshotSchema).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return empty, false, nil
	}
	if err != nil {
		return snapshot{}, false, fmt.Errorf("snapshot %s: %w", id, err)
	}
	snap, err := decodeState(raw)
	if err != nil {
		return snapshot{}, false, fmt.Errorf("snapshot %s: %w", id, err)
	}
	return snap, true, nil
}

func decodeState(raw []byte) (snapshot, error) {
	var st storedState
	if err := json.Unmarshal(raw, &st); err != nil {
		return snapshot{}, err
	}
	snap := snapshot{
		payment: st.Payment, createdAt: st.CreatedAt, updatedAt: st.UpdatedAt, chargeStart: st.ChargeStart,
		authStartedAt: st.AuthStartedAt, refundCreated: st.RefundCreated, refundUpdated: st.RefundUpdated,
	}
	if snap.refundCreated == nil {
		snap.refundCreated, snap.refundUpdated = map[uuid.UUID]time.Time{}, map[uuid.UUID]time.Time{}
	}
	return snap, nil
}

// encodeState leaves the customer out: the state keeps it sealed, and a plaintext customer from a
// v1 event must not be copied into a cache that erasure does not reach.
func encodeState(snap snapshot) ([]byte, error) {
	p := snap.payment
	p.Customer = domain.Customer{}
	return json.Marshal(storedState{
		Payment: p, CreatedAt: snap.createdAt, UpdatedAt: snap.updatedAt, ChargeStart: snap.chargeStart,
		AuthStartedAt: snap.authStartedAt, RefundCreated: snap.refundCreated, RefundUpdated: snap.refundUpdated,
	})
}

// saveSnapshot runs in the append's transaction when the version crossed a multiple of
// SnapshotEvery.
func (s *Service) saveSnapshot(ctx context.Context, tx pgx.Tx, before, after snapshot) error {
	every := s.cfg.SnapshotEvery
	if every <= 0 || after.payment.Version/every == before.payment.Version/every {
		return nil
	}
	return writeSnapshot(ctx, tx, after)
}

func writeSnapshot(ctx context.Context, tx pgx.Tx, snap snapshot) error {
	p := snap.payment
	raw, err := encodeState(snap)
	if err != nil {
		return fmt.Errorf("encode snapshot %s: %w", p.ID, err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO snapshots (stream_id, version, schema_version, state) VALUES ($1, $2, $3, $4)
		ON CONFLICT (stream_id) DO UPDATE SET version = EXCLUDED.version, schema_version = EXCLUDED.schema_version,
			state = EXCLUDED.state, created_at = now()
		WHERE snapshots.version < EXCLUDED.version OR snapshots.schema_version <> EXCLUDED.schema_version`,
		p.ID, p.Version, snapshotSchema, raw)
	if err != nil {
		return fmt.Errorf("save snapshot %s: %w", p.ID, err)
	}
	return nil
}
