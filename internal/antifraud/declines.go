package antifraud

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
)

const DeclinesConsumer = "antifraud-declines"

// DeclineCounter feeds the declines counts: a payment a bank declined adds to its card, device,
// IP and email. A card-testing burst shows this from its first dead cards, before any distinct
// cards limit is reached. Declines antifraud itself decided (fraud_suspected) or that never
// reached a bank are not counted, or the rules would count their own answers.
type DeclineCounter struct {
	store   *Store
	signals *RedisSignals
	svc     *Service
	counted *prometheus.CounterVec
}

func NewDeclineCounter(store *Store, signals *RedisSignals, svc *Service, reg prometheus.Registerer) *DeclineCounter {
	d := &DeclineCounter{store: store, signals: signals, svc: svc, counted: prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "antifraud_declines_counted_total", Help: "payment.declined events by what the consumer did with them.",
	}, []string{"result"})}
	reg.MustRegister(d.counted)
	return d
}

func (d *DeclineCounter) Handle(ctx context.Context, rec *kgo.Record) (kafka.Outcome, error) {
	var env contracts.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		return "", kafka.Permanent(fmt.Errorf("envelope: %w", err))
	}
	if env.SchemaVersion > contracts.SchemaVersion {
		return "", kafka.Permanent(fmt.Errorf("%s schema_version %d not supported", env.Type, env.SchemaVersion))
	}
	if env.Type != contracts.TypePaymentDeclined {
		return kafka.Ignored, nil
	}
	var declined contracts.PaymentDeclined
	if err := json.Unmarshal(env.Data, &declined); err != nil {
		return "", kafka.Permanent(fmt.Errorf("%s data: %w", env.Type, err))
	}
	if declined.Decline.Bank == "" {
		d.counted.WithLabelValues("not_a_bank_decline").Inc()
		return kafka.Ignored, nil
	}
	r, found, err := d.store.Decision(ctx, declined.PaymentID)
	if err != nil {
		return "", err
	}
	if !found {
		d.counted.WithLabelValues("no_decision").Inc()
		return kafka.Ignored, nil
	}
	retention := d.svc.DeclinesRetention()
	if retention <= 0 {
		d.counted.WithLabelValues("no_rule").Inc()
		return kafka.Ignored, nil
	}
	values := entityValues(Request{CardToken: r.CardToken, CardFingerprint: r.CardFingerprint, DeviceID: r.DeviceID, IP: r.IP, Email: r.Email})
	if err := d.signals.AddDecline(ctx, env.OccurredAt, declined.PaymentID.String(), values, retention); err != nil {
		return "", err
	}
	d.counted.WithLabelValues("counted").Inc()
	return kafka.Applied, nil
}
