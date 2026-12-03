package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
)

type RebuildStats struct {
	Streams   int
	Updated   int
	Unchanged int
	Differ    int
	Failed    int
}

// RebuildViews replays every stream into payment_view and refund_view while traffic runs. With
// check it writes nothing and counts the streams whose rows differ from the replay. Running it
// again is always safe: every write is an idempotent upsert that only moves a row forward.
func RebuildViews(ctx context.Context, pool *pgxpool.Pool, check bool, batch int, log *slog.Logger, reg prometheus.Registerer) (RebuildStats, error) {
	results := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payments_rebuild_streams_total", Help: "Streams replayed by rebuild-views, by result.",
	}, []string{"result"})
	reg.MustRegister(results)
	var (
		stats RebuildStats
		after uuid.UUID
	)
	for {
		rows, err := pool.Query(ctx, `SELECT stream_id FROM events WHERE version = 1 AND stream_id > $1 ORDER BY stream_id LIMIT $2`, after, batch)
		if err != nil {
			return stats, fmt.Errorf("list streams: %w", err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		if err != nil {
			return stats, fmt.Errorf("list streams: %w", err)
		}
		for _, id := range ids {
			result, err := rebuildStream(ctx, pool, id, check, log)
			if err != nil {
				log.WarnContext(ctx, "rebuild stream failed", slog.String("payment_id", id.String()), slog.Any("error", err))
				result = "failed"
			}
			results.WithLabelValues(result).Inc()
			stats.Streams++
			switch result {
			case "updated":
				stats.Updated++
			case "unchanged":
				stats.Unchanged++
			case "differs":
				stats.Differ++
			case "failed":
				stats.Failed++
			}
		}
		if len(ids) > 0 {
			log.InfoContext(ctx, "rebuild progress", slog.Int("streams", stats.Streams), slog.Int("updated", stats.Updated),
				slog.Int("differs", stats.Differ), slog.Int("failed", stats.Failed))
		}
		if len(ids) < batch {
			return stats, nil
		}
		after = ids[len(ids)-1]
	}
}

func rebuildStream(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, check bool, log *slog.Logger) (string, error) {
	snap, err := loadSnapshot(ctx, pool, id)
	if err != nil {
		return "", err
	}
	want, wantRefunds := snap.viewRows()
	got, gotRefunds, err := currentRows(ctx, pool, id)
	if err != nil {
		return "", err
	}
	diff := rowDiff(want, got, wantRefunds, gotRefunds)
	if len(diff) == 0 {
		return "unchanged", nil
	}
	if check {
		// A live append between the load and the read makes the view newer than the replay; that
		// is not a difference.
		if got != nil && got.Version > want.Version {
			return "unchanged", nil
		}
		log.WarnContext(ctx, "view differs from stream", slog.String("payment_id", id.String()), slog.Any("columns", diff))
		return "differs", nil
	}
	var written bool
	err = db.InTx(ctx, pool, func(tx pgx.Tx) error {
		var txErr error
		written, txErr = project(ctx, tx, snap)
		return txErr
	})
	if err != nil {
		return "", err
	}
	if !written {
		return "unchanged", nil
	}
	return "updated", nil
}

func currentRows(ctx context.Context, q db.Querier, id uuid.UUID) (*paymentRow, []refundRow, error) {
	var r paymentRow
	err := q.QueryRow(ctx, `
		SELECT id, merchant_id, status, amount_minor, currency, fee_minor, refunded_minor, decline_category, decline_code,
		       bank, risk_score, three_ds_result, version, created_at, updated_at
		FROM payment_view WHERE id = $1`, id).Scan(
		&r.ID, &r.MerchantID, &r.Status, &r.AmountMinor, &r.Currency, &r.FeeMinor, &r.RefundedMinor, &r.DeclineCategory,
		&r.DeclineCode, &r.Bank, &r.RiskScore, &r.ThreeDSResult, &r.Version, &r.CreatedAt, &r.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("payment_view %s: %w", id, err)
	}
	r.CreatedAt, r.UpdatedAt = r.CreatedAt.UTC(), r.UpdatedAt.UTC()
	rows, err := q.Query(ctx, `
		SELECT id, payment_id, status, amount_minor, currency, reason, failure_code, created_at, updated_at
		FROM refund_view WHERE payment_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, nil, fmt.Errorf("refund_view %s: %w", id, err)
	}
	refunds, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (refundRow, error) {
		var f refundRow
		scanErr := row.Scan(&f.ID, &f.PaymentID, &f.Status, &f.AmountMinor, &f.Currency, &f.Reason, &f.FailureCode, &f.CreatedAt, &f.UpdatedAt)
		f.CreatedAt, f.UpdatedAt = f.CreatedAt.UTC(), f.UpdatedAt.UTC()
		return f, scanErr
	})
	if err != nil {
		return nil, nil, fmt.Errorf("refund_view %s: %w", id, err)
	}
	return &r, refunds, nil
}

// rowDiff names the columns where the view differs from the replay; "missing" when the payment
// has no view row at all.
func rowDiff(want paymentRow, got *paymentRow, wantRefunds, gotRefunds []refundRow) []string {
	if got == nil {
		return []string{"missing"}
	}
	var out []string
	wv, gv := reflect.ValueOf(want), reflect.ValueOf(*got)
	for i := range wv.NumField() {
		if !reflect.DeepEqual(wv.Field(i).Interface(), gv.Field(i).Interface()) {
			out = append(out, wv.Type().Field(i).Name)
		}
	}
	byID := map[uuid.UUID]refundRow{}
	for _, r := range gotRefunds {
		byID[r.ID] = r
	}
	for _, r := range wantRefunds {
		if g, ok := byID[r.ID]; !ok || !reflect.DeepEqual(g, r) {
			out = append(out, "refund "+r.ID.String())
		}
	}
	return out
}

// SealLegacy rewrites every v1 PaymentCreated, whose customer is stored in plaintext, to v2 with
// the customer sealed. It is the one place that changes a stored event: crypto-shredding cannot
// erase what was never encrypted. Safe to run during traffic and to run again.
func SealLegacy(ctx context.Context, pool *pgxpool.Pool, customers *Customers, log *slog.Logger) (int, error) {
	const created = "PaymentCreated"
	var sealed int
	for {
		rows, err := pool.Query(ctx, `
			SELECT stream_id, payload FROM events WHERE type = $1 AND schema_version = 1 ORDER BY stream_id LIMIT 200`, created)
		if err != nil {
			return sealed, fmt.Errorf("legacy events: %w", err)
		}
		type legacy struct {
			StreamID uuid.UUID
			Payload  []byte
		}
		batch, err := pgx.CollectRows(rows, pgx.RowToStructByPos[legacy])
		if err != nil {
			return sealed, fmt.Errorf("legacy events: %w", err)
		}
		if len(batch) == 0 {
			log.InfoContext(ctx, "legacy events sealed", slog.Int("events", sealed))
			return sealed, nil
		}
		for _, l := range batch {
			err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
				var ev domain.PaymentCreated
				if err := json.Unmarshal(l.Payload, &ev); err != nil {
					return fmt.Errorf("decode %s: %w", l.StreamID, err)
				}
				s, err := customers.seal(ctx, tx, ev.MerchantID, ev.PaymentID, ev.Customer)
				if err != nil {
					return err
				}
				ev.Customer, ev.CustomerSealed = domain.Customer{}, s
				payload, err := json.Marshal(ev)
				if err != nil {
					return fmt.Errorf("encode %s: %w", l.StreamID, err)
				}
				_, err = tx.Exec(ctx, `
					UPDATE events SET payload = $1, schema_version = $2
					WHERE stream_id = $3 AND version = 1 AND type = $4 AND schema_version = 1`,
					payload, domain.SchemaVersion(created), l.StreamID, created)
				return err
			})
			if err != nil {
				return sealed, fmt.Errorf("seal %s: %w", l.StreamID, err)
			}
			sealed++
		}
	}
}
