// Package banksim is a fake acquiring bank. It is idempotent per attempt_id / refund_id like a
// real acquirer, which is what lets payments safely repeat a call after a crash.
package banksim

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Config struct {
	Latency   time.Duration
	SlowDelay time.Duration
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

type charge struct {
	result   ChargeResponse
	slow     bool
	requests int
}

type capture struct {
	amount   money.Amount
	refunded int64
}

type Server struct {
	cfg      Config
	requests *prometheus.CounterVec

	mu       sync.Mutex
	scripts  map[string][]string
	charges  map[string]*charge
	refunds  map[string]RefundResponse
	captures map[string]*capture
}

func New(cfg Config, reg prometheus.Registerer) *Server {
	s := &Server{
		cfg: cfg,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bank_sim_requests_total",
			Help: "Requests to the simulated bank by operation and result status.",
		}, []string{"operation", "status"}),
		scripts:  map[string][]string{},
		charges:  map[string]*charge{},
		refunds:  map[string]RefundResponse{},
		captures: map[string]*capture{},
	}
	reg.MustRegister(s.requests)
	return s
}

func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/charges", s.charge)
	mux.HandleFunc("GET /v1/charges/{attempt_id}", s.getCharge)
	mux.HandleFunc("POST /v1/refunds", s.refund)
	mux.HandleFunc("PUT /v1/test/cards/{token}/script", s.setScript)
}

var tokenOutcomes = map[string]string{
	"tok_ok":                 "",
	"tok_slow":               "",
	"tok_insufficient_funds": "insufficient_funds",
	"tok_do_not_honor":       "do_not_honor",
	"tok_stolen":             "stolen_card",
}

func (s *Server) charge(w http.ResponseWriter, r *http.Request) {
	var req ChargeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.AttemptID == "" || !req.Amount.IsPositive() {
		http.Error(w, "attempt_id and a positive amount are required", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	c, seen := s.charges[req.AttemptID]
	if !seen {
		c = s.newCharge(req.CardToken)
		if c.result.Status == "approved" {
			c.result.BankRef = "br_" + uuid.NewString()
			s.captures[c.result.BankRef] = &capture{amount: req.Amount}
		}
		s.charges[req.AttemptID] = c
	}
	c.requests++
	result, slow := c.result, c.slow
	s.mu.Unlock()

	delay := s.cfg.Latency
	if slow {
		delay = s.cfg.SlowDelay
	}
	if !sleep(r, delay) {
		return
	}
	s.requests.WithLabelValues("charge", result.Status).Inc()
	writeJSON(w, result)
}

var scriptOutcomes = map[string]bool{
	"approved": true, "insufficient_funds": true, "do_not_honor": true, "stolen_card": true, "slow": true,
}

// setScript makes the token answer the listed outcomes in order, one per new charge; the last one
// repeats. A repeated attempt_id is served from the stored result and does not use a step.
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

// newCharge runs under s.mu.
func (s *Server) newCharge(token string) *charge {
	script, scripted := s.scripts[token]
	if !scripted {
		return &charge{result: decideCharge(token), slow: token == "tok_slow"}
	}
	outcome := script[0]
	if len(script) > 1 {
		s.scripts[token] = script[1:]
	}
	switch outcome {
	case "approved":
		return &charge{result: ChargeResponse{Status: "approved"}}
	case "slow":
		return &charge{result: ChargeResponse{Status: "approved"}, slow: true}
	default:
		return &charge{result: ChargeResponse{Status: "declined", DeclineCode: outcome}}
	}
}

func decideCharge(token string) ChargeResponse {
	code, known := tokenOutcomes[token]
	switch {
	case !known:
		return ChargeResponse{Status: "declined", DeclineCode: "do_not_honor"}
	case code != "":
		return ChargeResponse{Status: "declined", DeclineCode: code}
	default:
		return ChargeResponse{Status: "approved"}
	}
}

func (s *Server) getCharge(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	c, ok := s.charges[r.PathValue("attempt_id")]
	var body map[string]any
	if ok {
		body = map[string]any{"status": c.result.Status, "bank_ref": c.result.BankRef, "requests": c.requests}
	}
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, body)
}

func (s *Server) refund(w http.ResponseWriter, r *http.Request) {
	var req RefundRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.RefundID == "" {
		http.Error(w, "refund_id is required", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	result, seen := s.refunds[req.RefundID]
	if !seen {
		result = s.decideRefund(req)
		s.refunds[req.RefundID] = result
	}
	s.mu.Unlock()

	if !sleep(r, s.cfg.Latency) {
		return
	}
	s.requests.WithLabelValues("refund", result.Status).Inc()
	writeJSON(w, result)
}

// decideRefund runs under s.mu.
func (s *Server) decideRefund(req RefundRequest) RefundResponse {
	c, ok := s.captures[req.BankRef]
	if !ok || !req.Amount.IsPositive() || req.Amount.Currency != c.amount.Currency ||
		req.Amount.Minor > c.amount.Minor-c.refunded {
		return RefundResponse{Status: "failed", FailureCode: "invalid_refund"}
	}
	c.refunded += req.Amount.Minor
	return RefundResponse{Status: "completed", BankRef: "rf_" + uuid.NewString()}
}

func sleep(r *http.Request, d time.Duration) bool {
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
