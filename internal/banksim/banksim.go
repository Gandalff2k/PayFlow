// Package banksim is a set of fake acquiring banks. Each bank is idempotent per attempt_id /
// refund_id like a real acquirer, which is what lets payments safely repeat a call after a crash.
package banksim

import (
	"cmp"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Config struct {
	Banks     []string
	Latency   time.Duration
	SlowDelay time.Duration
	// Profiles: per bank, a share of otherwise approved charges for plain approving cards
	// (tok_ok, tok_ok_*) that this bank declines with its own code.
	Profiles map[string]Profile
}

type Profile struct {
	Code string
	Rate float64
}

// ParseProfiles reads "bank_a=do_not_honor:0.08;bank_b=do_not_honor:0.03".
func ParseProfiles(spec string) (map[string]Profile, error) {
	out := map[string]Profile{}
	if strings.TrimSpace(spec) == "" {
		return out, nil
	}
	for item := range strings.SplitSeq(spec, ";") {
		name, rest, ok1 := strings.Cut(strings.TrimSpace(item), "=")
		code, rate, ok2 := strings.Cut(rest, ":")
		r, err := strconv.ParseFloat(rate, 64)
		if !ok1 || !ok2 || err != nil || r < 0 || r > 1 || code == "" {
			return nil, fmt.Errorf("bank profile %q: want bank=code:rate with rate in [0, 1]", item)
		}
		out[name] = Profile{Code: code, Rate: r}
	}
	return out, nil
}

type ChargeRequest struct {
	AttemptID string       `json:"attempt_id"`
	CardToken string       `json:"card_token"`
	Amount    money.Amount `json:"amount"`
}

type ChargeResponse struct {
	Status      string `json:"status"`
	DeclineCode string `json:"decline_code,omitempty"`
	BankRef     string `json:"bank_ref,omitempty"`
}

type RefundRequest struct {
	RefundID string       `json:"refund_id"`
	BankRef  string       `json:"bank_ref"`
	Amount   money.Amount `json:"amount"`
}

type RefundResponse struct {
	Status      string `json:"status"`
	FailureCode string `json:"failure_code,omitempty"`
	BankRef     string `json:"bank_ref,omitempty"`
}

const (
	ModeNormal = "normal"
	ModeDown   = "down"
	ModeSlow   = "slow"
)

type charge struct {
	token    string
	result   ChargeResponse
	readyAt  time.Time
	reversed bool
	requests int
}

type capture struct {
	amount   money.Amount
	refunded int64
}

type bank struct {
	name     string
	mode     string
	charges  map[string]*charge
	refunds  map[string]RefundResponse
	captures map[string]*capture
}

type Server struct {
	cfg      Config
	now      func() time.Time
	requests *prometheus.CounterVec

	mu      sync.Mutex
	scripts map[string][]string
	banks   map[string]*bank
}

func New(cfg Config, reg prometheus.Registerer) *Server {
	if len(cfg.Banks) == 0 {
		cfg.Banks = []string{"bank_a"}
	}
	s := &Server{
		cfg: cfg,
		now: time.Now,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bank_sim_requests_total",
			Help: "Requests to the simulated banks by bank, operation and result status.",
		}, []string{"bank", "operation", "status"}),
		scripts: map[string][]string{},
		banks:   map[string]*bank{},
	}
	for _, name := range cfg.Banks {
		s.banks[name] = &bank{name: name, mode: ModeNormal, charges: map[string]*charge{}, refunds: map[string]RefundResponse{}, captures: map[string]*capture{}}
	}
	reg.MustRegister(s.requests)
	return s
}

func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /banks/{bank}/v1/charges", s.charge)
	mux.HandleFunc("GET /banks/{bank}/v1/charges/{attempt_id}", s.getCharge)
	mux.HandleFunc("POST /banks/{bank}/v1/reversals", s.reverse)
	mux.HandleFunc("POST /banks/{bank}/v1/refunds", s.refund)
	mux.HandleFunc("PUT /v1/test/cards/{token}/script", s.setScript)
	mux.HandleFunc("GET /v1/test/cards/{token}/charges", s.cardCharges)
	mux.HandleFunc("GET /v1/test/banks", s.listBanks)
	mux.HandleFunc("PUT /v1/test/banks/{bank}/mode", s.setMode)
}

var tokenOutcomes = map[string]string{
	"tok_ok":                 "approved",
	"tok_slow":               "slow",
	"tok_insufficient_funds": "insufficient_funds",
	"tok_do_not_honor":       "do_not_honor",
	"tok_stolen":             "stolen_card",
}

var scriptOutcomes = map[string]bool{
	"approved": true, "insufficient_funds": true, "do_not_honor": true, "stolen_card": true,
	"processing_error": true, "slow": true, "lost": true,
}

// bankFor runs under s.mu.
func (s *Server) bankFor(w http.ResponseWriter, r *http.Request) (string, *bank, bool) {
	name := r.PathValue("bank")
	b, ok := s.banks[name]
	if !ok {
		http.Error(w, "unknown bank "+name, http.StatusNotFound)
	}
	return name, b, ok
}

func (s *Server) charge(w http.ResponseWriter, r *http.Request) {
	var req ChargeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.AttemptID == "" || !req.Amount.IsPositive() {
		http.Error(w, "attempt_id and a positive amount are required", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	name, b, ok := s.bankFor(w, r)
	if !ok {
		s.mu.Unlock()
		return
	}
	c, seen := b.charges[req.AttemptID]
	lost := false
	if !seen {
		c, lost = s.newCharge(b, req)
		if !lost {
			b.charges[req.AttemptID] = c
		}
	}
	var result ChargeResponse
	readyAt := s.now().Add(s.cfg.Latency)
	if !lost {
		c.requests++
		result = c.result
		if c.reversed {
			result = ChargeResponse{Status: "declined", DeclineCode: "reversed"}
		}
		readyAt = later(readyAt, c.readyAt)
	}
	s.mu.Unlock()

	if lost {
		// The bank never got it: hang until the caller gives up.
		<-r.Context().Done()
		return
	}
	if !sleep(r, readyAt.Sub(s.now())) {
		return
	}
	s.mu.Lock()
	if c.reversed {
		// Reversed while the charge was in flight.
		result = ChargeResponse{Status: "declined", DeclineCode: "reversed"}
	}
	s.mu.Unlock()
	s.requests.WithLabelValues(name, "charge", result.Status).Inc()
	writeJSON(w, result)
}

// newCharge runs under s.mu. lost means the request never reached the bank.
func (s *Server) newCharge(b *bank, req ChargeRequest) (*charge, bool) {
	c := &charge{token: req.CardToken, readyAt: s.now()}
	if b.mode == ModeDown {
		// The bank fails before reaching the issuer, so the card's script is not used.
		c.result = ChargeResponse{Status: "declined", DeclineCode: "processing_error"}
		return c, false
	}
	outcome, scripted := s.nextOutcome(req.CardToken)
	if p, ok := s.cfg.Profiles[b.name]; ok && !scripted && outcome == "approved" && draw(b.name, req.AttemptID) < p.Rate {
		outcome = p.Code
	}
	if outcome == "lost" {
		return nil, true
	}
	if outcome == "slow" || b.mode == ModeSlow {
		c.readyAt = s.now().Add(s.cfg.SlowDelay)
	}
	switch outcome {
	case "approved", "slow":
		c.result = ChargeResponse{Status: "approved", BankRef: "br_" + uuid.NewString()}
		b.captures[c.result.BankRef] = &capture{amount: req.Amount}
	default:
		c.result = ChargeResponse{Status: "declined", DeclineCode: outcome}
	}
	return c, false
}

// nextOutcome runs under s.mu. A scripted token answers its steps in order across all banks, one
// per new charge; the last step repeats.
func (s *Server) nextOutcome(token string) (string, bool) {
	script, scripted := s.scripts[token]
	if !scripted {
		if o, known := tokenOutcomes[token]; known {
			return o, false
		}
		// Token families give each simulated customer a card of their own with a known outcome.
		switch {
		case strings.HasPrefix(token, "tok_ok_"):
			return "approved", false
		case strings.HasPrefix(token, "tok_insufficient_funds_"):
			return "insufficient_funds", false
		}
		return "do_not_honor", false
	}
	if len(script) > 1 {
		s.scripts[token] = script[1:]
	}
	return script[0], true
}

// draw maps (bank, attempt) to [0, 1): the same attempt always gets the same answer, as an
// idempotent bank must give, and runs are reproducible.
func draw(bank, attemptID string) float64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(bank + "/" + attemptID))
	return float64(h.Sum64()>>11) / (1 << 53)
}

func (s *Server) getCharge(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	_, b, ok := s.bankFor(w, r)
	if !ok {
		s.mu.Unlock()
		return
	}
	c, found := b.charges[r.PathValue("attempt_id")]
	var body map[string]any
	if found {
		status := c.result.Status
		switch {
		case c.reversed:
			status = "reversed"
		case s.now().Before(c.readyAt):
			status = "pending"
		}
		body = map[string]any{"status": status, "requests": c.requests}
		if status == c.result.Status {
			body["bank_ref"], body["decline_code"] = c.result.BankRef, c.result.DeclineCode
		}
	}
	s.mu.Unlock()
	if !found {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, body)
}

// reverse voids the attempt whatever state it is in. For an attempt the bank never saw it leaves
// a tombstone, so the original request arriving later charges nothing.
func (s *Server) reverse(w http.ResponseWriter, r *http.Request) {
	var req struct {
		AttemptID string `json:"attempt_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.AttemptID == "" {
		http.Error(w, "attempt_id is required", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	name, b, ok := s.bankFor(w, r)
	if !ok {
		s.mu.Unlock()
		return
	}
	c, seen := b.charges[req.AttemptID]
	if !seen {
		c = &charge{result: ChargeResponse{Status: "declined", DeclineCode: "reversed"}}
		b.charges[req.AttemptID] = c
	}
	if !c.reversed {
		c.reversed = true
		delete(b.captures, c.result.BankRef)
	}
	s.mu.Unlock()

	if !sleep(r, s.cfg.Latency) {
		return
	}
	s.requests.WithLabelValues(name, "reversal", "reversed").Inc()
	writeJSON(w, map[string]string{"status": "reversed"})
}

func (s *Server) refund(w http.ResponseWriter, r *http.Request) {
	var req RefundRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.RefundID == "" {
		http.Error(w, "refund_id is required", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	name, b, ok := s.bankFor(w, r)
	if !ok {
		s.mu.Unlock()
		return
	}
	result, seen := b.refunds[req.RefundID]
	if !seen {
		result = decideRefund(b, req)
		b.refunds[req.RefundID] = result
	}
	s.mu.Unlock()

	if !sleep(r, s.cfg.Latency) {
		return
	}
	s.requests.WithLabelValues(name, "refund", result.Status).Inc()
	writeJSON(w, result)
}

// decideRefund runs under s.mu.
func decideRefund(b *bank, req RefundRequest) RefundResponse {
	c, ok := b.captures[req.BankRef]
	if !ok || !req.Amount.IsPositive() || req.Amount.Currency != c.amount.Currency ||
		req.Amount.Minor > c.amount.Minor-c.refunded {
		return RefundResponse{Status: "failed", FailureCode: "invalid_refund"}
	}
	c.refunded += req.Amount.Minor
	return RefundResponse{Status: "completed", BankRef: "rf_" + uuid.NewString()}
}

// setScript makes the token answer the listed outcomes in order, one per new charge on any bank;
// the last one repeats. A repeated attempt_id is served from the stored result and does not use a
// step.
func (s *Server) setScript(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Outcomes []string `json:"outcomes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Outcomes) == 0 {
		http.Error(w, "outcomes are required", http.StatusBadRequest)
		return
	}
	for _, o := range body.Outcomes {
		if !scriptOutcomes[o] {
			http.Error(w, "unknown outcome "+o, http.StatusBadRequest)
			return
		}
	}
	s.mu.Lock()
	s.scripts[r.PathValue("token")] = body.Outcomes
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

type CardCharge struct {
	Bank      string `json:"bank"`
	AttemptID string `json:"attempt_id"`
	Status    string `json:"status"`
	Reversed  bool   `json:"reversed"`
	Requests  int    `json:"requests"`
}

// cardCharges lists every charge the banks hold for a token, so a test can count real charges.
func (s *Server) cardCharges(w http.ResponseWriter, r *http.Request) {
	token := r.PathValue("token")
	s.mu.Lock()
	out := []CardCharge{}
	for name, b := range s.banks {
		for id, c := range b.charges {
			if c.token == token {
				out = append(out, CardCharge{Bank: name, AttemptID: id, Status: c.result.Status, Reversed: c.reversed, Requests: c.requests})
			}
		}
	}
	s.mu.Unlock()
	slices.SortFunc(out, func(a, b CardCharge) int {
		if a.Bank != b.Bank {
			return cmp.Compare(a.Bank, b.Bank)
		}
		return cmp.Compare(a.AttemptID, b.AttemptID)
	})
	writeJSON(w, out)
}

func (s *Server) listBanks(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	out := make([]map[string]string, 0, len(s.cfg.Banks))
	for _, name := range s.cfg.Banks {
		out = append(out, map[string]string{"bank": name, "mode": s.banks[name].mode})
	}
	s.mu.Unlock()
	writeJSON(w, out)
}

func (s *Server) setMode(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Mode string `json:"mode"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil ||
		(body.Mode != ModeNormal && body.Mode != ModeDown && body.Mode != ModeSlow) {
		http.Error(w, "mode must be normal, down or slow", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	_, b, ok := s.bankFor(w, r)
	if ok {
		b.mode = body.Mode
	}
	s.mu.Unlock()
	if ok {
		w.WriteHeader(http.StatusNoContent)
	}
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func sleep(r *http.Request, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-r.Context().Done():
		return false
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
