package trafficgen

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

type Config struct {
	PaymentsURLs []string
	VaultURL     string
	BillingURL   string
	// BankSimURL is where a customer on a 3DS challenge reads the code "sent by SMS" and answers.
	BankSimURL string
	// A legit customer on a challenge leaves with probability ThreeDSAbandon; one who passed
	// never comes back to the merchant with probability ThreeDSNoReturn.
	ThreeDSAbandon  float64
	ThreeDSNoReturn float64
	ThreeDSThink    time.Duration
	Seed            uint64
	MaxInFlight     int
	Timeout         time.Duration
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
	// plans holds each subscription merchant's plan id once created.
	plans map[string]string

	rngMu sync.Mutex
	rng   *rand.Rand

	labelsMu sync.Mutex
	// labels is the ground truth of every payment created since start, for the rule report. It
	// grows with the run: a 10-minute demo is a few thousand rows.
	labels []Labelled
}

type Labelled struct {
	PaymentID string    `json:"payment_id"`
	Scenario  string    `json:"scenario"`
	Label     string    `json:"label"`
	At        time.Time `json:"at"`
}

func (r *Runner) Labels() []Labelled {
	r.labelsMu.Lock()
	defer r.labelsMu.Unlock()
	return append([]Labelled(nil), r.labels...)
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
		plans:     map[string]string{},
		rng:       rand.New(rand.NewPCG(cfg.Seed, 5)), //nolint:gosec // seeded on purpose: the same seed must give the same customers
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
			var outcome string
			if p.Subscribe {
				outcome = r.subscribe(context.WithoutCancel(ctx), p)
			} else {
				outcome = r.send(context.WithoutCancel(ctx), p, s.Name(), s.Label())
			}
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
	OutcomeSubscribed    = "subscribed"
	// 3DS: the customer left the challenge, failed it, or passed and never came back (the
	// payment is then settled by payments' deadline sweep, not seen here).
	OutcomeAbandoned   = "abandoned"
	OutcomeDeclined3DS = "declined_3ds"
	OutcomeNoReturn    = "no_return"
)

func (r *Runner) send(ctx context.Context, p Payment, scenario, label string) string {
	token, err := r.token(ctx, p)
	if err != nil {
		r.log.WarnContext(ctx, "tokenize failed", slog.Any("error", err))
		return OutcomeError
	}
	body := map[string]any{
		"amount":     map[string]any{"minor": p.AmountMinor, "currency": "USD"},
		"card_token": token,
		"customer":   p.Customer,
	}
	var out paymentOut
	status, err := r.call(ctx, http.MethodPost, r.paymentsURL()+"/v1/payments", p.MerchantID, uuid.NewString(), body, &out)
	if err != nil || status >= 300 {
		r.log.WarnContext(ctx, "payment request failed", slog.Int("status", status), slog.Any("error", err))
		return OutcomeError
	}
	if out.ID != "" {
		r.labelsMu.Lock()
		r.labels = append(r.labels, Labelled{PaymentID: out.ID, Scenario: scenario, Label: label, At: time.Now().UTC()})
		r.labelsMu.Unlock()
	}
	if out.Status == "requires_action" && out.NextAction != nil {
		return r.challenge(ctx, p, label, out)
	}
	return out.classify()
}

type paymentOut struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	Decline *struct {
		Code string `json:"code"`
	} `json:"decline"`
	NextAction *struct {
		ChallengeID string `json:"challenge_id"`
	} `json:"next_action"`
}

func (o paymentOut) classify() string {
	if o.Status == "declined" && o.Decline != nil && strings.HasPrefix(o.Decline.Code, "authentication_") {
		return OutcomeDeclined3DS
	}
	return Classify(o.Status, o.Decline != nil && o.Decline.Code == "fraud_suspected")
}

func (r *Runner) paymentsURL() string {
	return r.cfg.PaymentsURLs[r.next.Add(1)%uint64(len(r.cfg.PaymentsURLs))]
}

// challenge is the customer on the 3DS page. A legit customer reads the code from their phone
// (bank-sim) and answers it, or leaves; a fraudster has the card, not the phone, so they try a
// made-up code or leave. Then the customer comes back to the merchant, which confirms.
func (r *Runner) challenge(ctx context.Context, p Payment, label string, created paymentOut) string {
	r.rngMu.Lock()
	leave, noReturn := r.rng.Float64(), r.rng.Float64()
	think := time.Duration(r.rng.Int64N(int64(r.cfg.ThreeDSThink) + 1))
	r.rngMu.Unlock()
	if label == LabelLegit && leave < r.cfg.ThreeDSAbandon || label != LabelLegit && leave < 0.5 {
		return OutcomeAbandoned
	}
	t := time.NewTimer(think)
	select {
	case <-ctx.Done():
		t.Stop()
		return OutcomeError
	case <-t.C:
	}
	challengeURL := r.cfg.BankSimURL + "/acs/v1/challenges/" + created.NextAction.ChallengeID
	otp := "000000x"
	if label == LabelLegit {
		var code struct {
			OTP string `json:"otp"`
		}
		if status, err := r.call(ctx, http.MethodGet, r.cfg.BankSimURL+"/v1/test/acs/challenges/"+created.NextAction.ChallengeID+"/otp", "", "", nil, &code); err != nil || status != http.StatusOK {
			return OutcomeError
		}
		otp = code.OTP
	}
	if status, err := r.call(ctx, http.MethodPost, challengeURL+"/answer", "", "", map[string]string{"otp": otp}, nil); err != nil || status != http.StatusOK {
		return OutcomeError
	}
	if label == LabelLegit && noReturn < r.cfg.ThreeDSNoReturn {
		return OutcomeNoReturn
	}
	var out paymentOut
	status, err := r.call(ctx, http.MethodPost, r.paymentsURL()+"/v1/payments/"+created.ID+"/confirm", p.MerchantID, "", nil, &out)
	if err != nil || status >= 300 {
		return OutcomeError
	}
	return out.classify()
}

// call sends JSON (body may be nil) and decodes a 2xx answer into out (may be nil).
func (r *Runner) call(ctx context.Context, method, url, merchantID, key string, body, out any) (int, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("encode: %w", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return 0, fmt.Errorf("request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if merchantID != "" {
		req.Header.Set("X-Merchant-Id", merchantID)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", method, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if out != nil && resp.StatusCode < 300 {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode: %w", err)
		}
	}
	return resp.StatusCode, nil
}

// subscribe signs the customer up; billing charges the first period at once and renews on its own,
// so the outcome here is only whether the subscription was created.
func (r *Runner) subscribe(ctx context.Context, p Payment) string {
	planID, err := r.plan(ctx, p.MerchantID)
	if err != nil {
		r.log.WarnContext(ctx, "plan failed", slog.Any("error", err))
		return OutcomeError
	}
	token, err := r.token(ctx, p)
	if err != nil {
		r.log.WarnContext(ctx, "tokenize failed", slog.Any("error", err))
		return OutcomeError
	}
	status, err := r.call(ctx, http.MethodPost, r.cfg.BillingURL+"/v1/subscriptions", p.MerchantID, uuid.NewString(),
		map[string]any{"plan_id": planID, "customer_ref": p.CustomerRef, "card_token": token}, nil)
	if err != nil || status != http.StatusCreated {
		r.log.WarnContext(ctx, "subscription failed", slog.Int("status", status), slog.Any("error", err))
		return OutcomeError
	}
	return OutcomeSubscribed
}

// plan creates the merchant's plan once; the fixed idempotency key makes a second runner, or a
// restart, get the same plan back.
func (r *Runner) plan(ctx context.Context, merchantID string) (string, error) {
	r.savedMu.Lock()
	id, ok := r.plans[merchantID]
	r.savedMu.Unlock()
	if ok {
		return id, nil
	}
	var out struct {
		ID string `json:"id"`
	}
	status, err := r.call(ctx, http.MethodPost, r.cfg.BillingURL+"/v1/plans", merchantID, fmt.Sprintf("trafficgen-plan-%d-%d", PlanMinutes, PlanAmountMinor),
		map[string]any{
			"name": "Monthly (compressed)", "amount": map[string]any{"minor": PlanAmountMinor, "currency": "USD"},
			"interval": "minute", "interval_count": PlanMinutes,
		}, &out)
	if err != nil {
		return "", err
	}
	if status != http.StatusCreated || out.ID == "" {
		return "", fmt.Errorf("create plan: status %d", status)
	}
	r.savedMu.Lock()
	r.plans[merchantID] = out.ID
	r.savedMu.Unlock()
	return out.ID, nil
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
