package antifraud

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/inbox"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
)

const DisputesConsumer = "antifraud-disputes"

// DisputeLearner blocks what a lost fraud dispute proved bad: the card and the device of that
// payment's decision. IP and email are left alone: IPs are shared (offices) and emails are cheap.
type DisputeLearner struct {
	store  *Store
	log    *slog.Logger
	blocks *prometheus.CounterVec
}

func NewDisputeLearner(store *Store, log *slog.Logger, reg prometheus.Registerer) *DisputeLearner {
	l := &DisputeLearner{store: store, log: log, blocks: prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "antifraud_dispute_blocks_total", Help: "Lost fraud disputes handled, by whether a decision was found to block.",
	}, []string{"result"})}
	reg.MustRegister(l.blocks)
	return l
}

func (l *DisputeLearner) Handle(ctx context.Context, rec *kgo.Record) (kafka.Outcome, error) {
	var env contracts.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		return "", kafka.Permanent(fmt.Errorf("envelope: %w", err))
	}
	if env.SchemaVersion > contracts.SchemaVersion {
		return "", kafka.Permanent(fmt.Errorf("%s schema_version %d not supported", env.Type, env.SchemaVersion))
	}
	if env.Type != contracts.TypeDisputeLost {
		return kafka.Ignored, nil
	}
	var lost contracts.DisputeLost
	if err := json.Unmarshal(env.Data, &lost); err != nil {
		return "", kafka.Permanent(fmt.Errorf("%s data: %w", env.Type, err))
	}
	if !lost.Fraud {
		return kafka.Ignored, nil
	}

	result := kafka.Applied
	err := db.InTx(ctx, l.store.pool, func(tx pgx.Tx) error {
		dup, err := inbox.Seen(ctx, tx, DisputesConsumer, env.EventID)
		if err != nil || dup {
			result = kafka.Duplicate
			return err
		}
		r, err := scanRecord(tx.QueryRow(ctx, `SELECT `+recordColumns+` FROM decisions WHERE payment_id = $1`, lost.PaymentID))
		if errors.Is(err, pgx.ErrNoRows) {
			// Checked before antifraud existed, or never checked: nothing to learn from.
			l.blocks.WithLabelValues("no_decision").Inc()
			return nil
		}
		if err != nil {
			return fmt.Errorf("load decision %s: %w", lost.PaymentID, err)
		}
		reason := "dispute_lost:" + lost.DisputeID.String()
		card := Request{CardToken: r.CardToken, CardFingerprint: r.CardFingerprint}.Card()
		for _, e := range []BlocklistEntry{{Kind: "card", Value: card, Reason: reason}, {Kind: "device", Value: r.DeviceID, Reason: reason}} {
			if e.Value == "" {
				continue
			}
			if _, err := tx.Exec(ctx, `INSERT INTO blocklist (kind, value, reason) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
				e.Kind, e.Value, e.Reason); err != nil {
				return fmt.Errorf("block %s: %w", e.Kind, err)
			}
		}
		l.blocks.WithLabelValues("blocked").Inc()
		l.log.InfoContext(ctx, "blocked card and device of a lost fraud dispute",
			slog.String("payment_id", lost.PaymentID.String()), slog.String("dispute_id", lost.DisputeID.String()))
		return nil
	})
	if err != nil {
		return "", err
	}
	return result, nil
}
