package antifraud

import (
	"context"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type Gatherer interface {
	Gather(ctx context.Context, now time.Time, req Request, rs *Ruleset) (Gathered, error)
}

type Service struct {
	store   *Store
	rules   *Rules
	signals Gatherer
	threeDS map[string]string
	now     func() time.Time

	checks   *prometheus.CounterVec
	fired    *prometheus.CounterVec
	score    *prometheus.HistogramVec
	duration prometheus.Histogram
	capped   prometheus.Counter
}

// threeDS maps a merchant to its 3DS policy; a merchant not in it is never challenged.
func NewService(store *Store, rules *Rules, signals Gatherer, threeDS map[string]string, reg prometheus.Registerer) *Service {
	s := &Service{
		store: store, rules: rules, signals: signals, threeDS: threeDS, now: time.Now,
		checks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "antifraud_checks_total", Help: "Checks by decision and active rule fired (none when no rule fired).",
		}, []string{"decision", "rule"}),
		fired: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "antifraud_rule_fired_total", Help: "Rule versions that fired, active and shadow.",
		}, []string{"rule", "version", "mode"}),
		score: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "antifraud_score", Help: "Score of each check by decision.",
			Buckets: []float64{0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100},
		}, []string{"decision"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "antifraud_check_duration_seconds",
			Help:    "Server-side Check duration.",
			Buckets: []float64{.001, .0025, .005, .01, .02, .03, .05, .075, .1, .25},
		}),
		capped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "antifraud_link_fanout_capped_total", Help: "Checks whose link search skipped members of a node over the fan-out cap.",
		}),
	}
	reg.MustRegister(s.checks, s.fired, s.score, s.duration, s.capped)
	return s
}

// Check is idempotent per payment: a payment that already has a decision gets it back, and its
// signals are not counted again.
func (s *Service) Check(ctx context.Context, req Request) (Record, error) {
	start := s.now()
	defer func() { s.duration.Observe(time.Since(start).Seconds()) }()

	if existing, found, err := s.store.Decision(ctx, req.PaymentID); err != nil || found {
		return existing, err
	}
	rs := s.rules.Current()
	g, err := s.signals.Gather(ctx, start, req, rs)
	if err != nil {
		return Record{}, err
	}
	if g.FanoutCapped {
		s.capped.Inc()
	}
	sig := Signals{
		MerchantInitiated: req.MerchantInitiated, Amount: req.Amount, Counts: g.Counts, LinkHops: g.LinkHops,
		Present: map[string]bool{}, Blocked: map[string]bool{},
	}
	for kind, v := range entityValues(req) {
		if v != "" {
			sig.Present[kind] = true
			sig.Blocked[kind] = rs.Blocked[kind+":"+v]
		}
	}
	policy := s.threeDS[req.MerchantID]
	active := decide(rs.Active, rs.Scoring, sig, policy)
	shadow := decide(rs.withShadow(), rs.Scoring, sig, policy)

	hits := make([]Hit, 0, len(active.Fired))
	for _, r := range active.Fired {
		hits = append(hits, Hit{RuleID: r.RuleID, Version: r.Version, Mode: ModeActive})
	}
	for _, r := range rs.Shadow {
		if r.fires(sig) {
			hits = append(hits, Hit{RuleID: r.RuleID, Version: r.Version, Mode: ModeShadow})
		}
	}
	saved, created, err := s.store.SaveDecision(ctx, Record{
		PaymentID: req.PaymentID, MerchantID: req.MerchantID, Decision: active.Decision, Rules: ruleNames(active.Fired),
		CardToken: req.CardToken, CardFingerprint: req.CardFingerprint, DeviceID: req.DeviceID, IP: req.IP, Email: req.Email,
		DeviceCards: longestCount(g.Counts, EntityDevice), IPCards: longestCount(g.Counts, EntityIP), Amount: req.Amount,
		LatencyUS: int(time.Since(start).Microseconds()),
		Score:     active.Score, ShadowDecision: shadow.Decision, RulesetVersion: rs.Version, Hits: hits,
	})
	if err != nil {
		return Record{}, err
	}
	if created {
		s.observe(active, hits)
	}
	return saved, nil
}

func (s *Service) observe(v Verdict, hits []Hit) {
	s.score.WithLabelValues(string(v.Decision)).Observe(float64(v.Score))
	if len(v.Fired) == 0 {
		s.checks.WithLabelValues(string(v.Decision), "none").Inc()
	}
	for _, r := range v.Fired {
		s.checks.WithLabelValues(string(v.Decision), r.RuleID).Inc()
	}
	for _, h := range hits {
		s.fired.WithLabelValues(h.RuleID, strconv.Itoa(h.Version), h.Mode).Inc()
	}
}

// longestCount is the distinct cards seen under the key over the longest window a rule counts
// them in, for the console's "cards per device / ip" column; 0 when no rule counts them.
func longestCount(counts map[counter]int, key string) int {
	var best counter
	for c := range counts {
		if c.Key == key && c.Count == CountDistinctCards && c.Window > best.Window {
			best = c
		}
	}
	return counts[best]
}

// DeclinesRetention is how long the declines a rule may count are kept.
func (s *Service) DeclinesRetention() time.Duration {
	rs := s.rules.Current()
	var d time.Duration
	for _, key := range []string{EntityCard, EntityDevice, EntityIP, EntityEmail} {
		d = max(d, rs.retention(key, CountDeclines))
	}
	return d
}
