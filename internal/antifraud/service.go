package antifraud

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type Service struct {
	store    *Store
	velocity *Velocity
	limits   Limits
	now      func() time.Time

	checks   *prometheus.CounterVec
	duration prometheus.Histogram
}

func NewService(store *Store, velocity *Velocity, limits Limits, reg prometheus.Registerer) *Service {
	s := &Service{
		store: store, velocity: velocity, limits: limits, now: time.Now,
		checks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "antifraud_checks_total", Help: "Checks by decision and rule fired (none when approved).",
		}, []string{"decision", "rule"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "antifraud_check_duration_seconds",
			Help:    "Server-side Check duration.",
			Buckets: []float64{.001, .0025, .005, .01, .02, .03, .05, .075, .1, .25},
		}),
	}
	reg.MustRegister(s.checks, s.duration)
	return s
}

// Check is idempotent per payment: a payment that already has a decision gets it back, and its
// card is not counted again.
func (s *Service) Check(ctx context.Context, req Request) (Record, error) {
	start := s.now()
	defer func() { s.duration.Observe(time.Since(start).Seconds()) }()

	if existing, found, err := s.store.Decision(ctx, req.PaymentID); err != nil || found {
		return existing, err
	}
	blocked, err := s.store.Blocklisted(ctx, req)
	if err != nil {
		return Record{}, err
	}
	deviceCards, ipCards, err := s.velocity.Count(ctx, start, req.Card(), req.DeviceID, req.IP)
	if err != nil {
		return Record{}, err
	}
	decision, rules := Evaluate(Facts{Blocklisted: blocked, DeviceCards: deviceCards, IPCards: ipCards}, s.limits)
	saved, err := s.store.SaveDecision(ctx, Record{
		PaymentID: req.PaymentID, MerchantID: req.MerchantID, Decision: decision, Rules: append([]string{}, rules...),
		CardToken: req.CardToken, CardFingerprint: req.CardFingerprint, DeviceID: req.DeviceID, IP: req.IP, Email: req.Email,
		DeviceCards: deviceCards, IPCards: ipCards, Amount: req.Amount,
		LatencyUS: int(time.Since(start).Microseconds()),
	})
	if err != nil {
		return Record{}, err
	}
	if len(rules) == 0 {
		s.checks.WithLabelValues(string(decision), "none").Inc()
	}
	for _, rule := range rules {
		s.checks.WithLabelValues(string(decision), rule).Inc()
	}
	return saved, nil
}
