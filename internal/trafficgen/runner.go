package trafficgen

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

type Config struct {
	PaymentsURLs []string
	VaultURL     string
	MaxInFlight  int
	Timeout      time.Duration
}

// Runner sends each scenario's payments at its own rate. Rates change at run time; 0 stops a
// scenario. A tick that finds MaxInFlight requests still open is dropped and counted, so a slow
// system shows up as dropped traffic, not as an ever-growing queue.
type Runner struct {
	cfg      Config
	client   *http.Client
	log      *slog.Logger
	inFlight chan struct{}
	next     atomic.Uint64

	payments *prometheus.CounterVec
	dropped  *prometheus.CounterVec

	mu        sync.Mutex
	ctx       context.Context
	scenarios map[string]*running
	wg        sync.WaitGroup

	savedMu sync.Mutex
	// saved holds each returning customer's token by card, like a merchant's saved card.
	saved map[string]string
}

type running struct {
	scenario Scenario
	rate     float64
	stop     context.CancelFunc
}

func NewRunner(cfg Config, scenarios []Scenario, log *slog.Logger, reg prometheus.Registerer) *Runner {
	r := &Runner{
		cfg: cfg, log: log, client: &http.Client{Timeout: cfg.Timeout},
		inFlight:  make(chan struct{}, cfg.MaxInFlight),
		scenarios: map[string]*running{},
		saved:     map[string]string{},
		payments: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "trafficgen_payments_total", Help: "Payments sent, by scenario, merchant, ground-truth label and outcome.",
		}, []string{"scenario", "merchant", "label", "outcome"}),
		dropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "trafficgen_dropped_total", Help: "Ticks skipped because too many requests were in flight.",
		}, []string{"scenario"}),
	}
	for _, s := range scenarios {
		r.scenarios[s.Name()] = &running{scenario: s}
	}
	reg.MustRegister(r.payments, r.dropped)
	return r
}

// Run holds the scenarios' lifetime: they start when a rate is set and stop with ctx.
func (r *Runner) Run(ctx context.Context) error {
	r.mu.Lock()
	r.ctx = ctx
	r.mu.Unlock()
	<-ctx.Done()
	r.mu.Lock()
	for _, s := range r.scenarios {
		if s.stop != nil {
			s.stop()
		}
	}
	r.mu.Unlock()
	r.wg.Wait()
	return nil
}

type ScenarioState struct {
	Name  string  `json:"name"`
	Label string  `json:"label"`
	Rate  float64 `json:"rate"`
}

func (r *Runner) Scenarios() []ScenarioState {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]ScenarioState, 0, len(r.scenarios))
	for name, s := range r.scenarios {
		out = append(out, ScenarioState{Name: name, Label: s.scenario.Label(), Rate: s.rate})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

var (
	ErrUnknownScenario = fmt.Errorf("unknown scenario")
	ErrNotRunning      = fmt.Errorf("runner not started")
)

func (r *Runner) SetRate(name string, rate float64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.scenarios[name]
	if !ok {
		return ErrUnknownScenario
	}
	if r.ctx == nil {
		return ErrNotRunning
	}
	if s.stop != nil {
		s.stop()
		s.stop = nil
	}
	s.rate = rate
	if rate <= 0 {
		return nil
	}
	ctx, stop := context.WithCancel(r.ctx)
	s.stop = stop
	interval := time.Duration(float64(time.Second) / rate)
	r.wg.Go(func() { r.loop(ctx, s.scenario, interval) })
	return nil
}

func (r *Runner) loop(ctx context.Context, s Scenario, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		select {
		case r.inFlight <- struct{}{}:
		default:
			r.dropped.WithLabelValues(s.Name()).Inc()
			continue
		}
		p := s.Next()
		r.wg.Go(func() {
			defer func() { <-r.inFlight }()
			outcome := r.send(context.WithoutCancel(ctx), p)
			r.payments.WithLabelValues(s.Name(), p.MerchantID, s.Label(), outcome).Inc()
		})
	}
}

const (
	OutcomeCaptured      = "captured"
	OutcomeDeclinedFraud = "declined_fraud"
	OutcomeDeclinedBank  = "declined_bank"
	OutcomeProcessing    = "processing"
	OutcomeError         = "error"
)

func (r *Runner) send(ctx context.Context, p Payment) string {
	token, err := r.token(ctx, p)
	if err != nil {
		r.log.WarnContext(ctx, "tokenize failed", slog.Any("error", err))
		return OutcomeError
	}
	body, err := json.Marshal(map[string]any{
		"amount":     map[string]any{"minor": p.AmountMinor, "currency": "USD"},
		"card_token": token,
		"customer":   p.Customer,
	})
	if err != nil {
		return OutcomeError
	}
	url := r.cfg.PaymentsURLs[r.next.Add(1)%uint64(len(r.cfg.PaymentsURLs))] + "/v1/payments"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return OutcomeError
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Merchant-Id", p.MerchantID)
	req.Header.Set("Idempotency-Key", uuid.NewString())
	resp, err := r.client.Do(req)
	if err != nil {
		r.log.WarnContext(ctx, "payment request failed", slog.Any("error", err))
		return OutcomeError
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct {
		Status  string `json:"status"`
		Decline *struct {
			Code string `json:"code"`
		} `json:"decline"`
	}
	if resp.StatusCode >= 300 || json.NewDecoder(resp.Body).Decode(&out) != nil {
		return OutcomeError
	}
	return Classify(out.Status, out.Decline != nil && out.Decline.Code == "fraud_suspected")
}

func (r *Runner) token(ctx context.Context, p Payment) (string, error) {
	if p.SavedCard {
		r.savedMu.Lock()
		token, ok := r.saved[p.PAN]
		r.savedMu.Unlock()
		if ok {
			return token, nil
		}
	}
	token, err := r.tokenize(ctx, p.PAN)
	if err != nil {
		return "", err
	}
	if p.SavedCard {
		r.savedMu.Lock()
		r.saved[p.PAN] = token
		r.savedMu.Unlock()
	}
	return token, nil
}

// tokenize never puts the PAN into an error.
func (r *Runner) tokenize(ctx context.Context, pan string) (string, error) {
	body, err := json.Marshal(map[string]any{"pan": pan, "exp_month": 12, "exp_year": time.Now().Year() + 3})
	if err != nil {
		return "", fmt.Errorf("encode card: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.cfg.VaultURL+"/v1/cards", bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("tokenize request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("tokenize: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct {
		Token string `json:"token"`
	}
	if resp.StatusCode != http.StatusCreated || json.NewDecoder(resp.Body).Decode(&out) != nil || out.Token == "" {
		return "", fmt.Errorf("tokenize: vault returned %d", resp.StatusCode)
	}
	return out.Token, nil
}

func Classify(status string, fraudDecline bool) string {
	switch {
	case status == "captured":
		return OutcomeCaptured
	case status == "declined" && fraudDecline:
		return OutcomeDeclinedFraud
	case status == "declined":
		return OutcomeDeclinedBank
	case status == "processing":
		return OutcomeProcessing
	default:
		return OutcomeError
	}
}
