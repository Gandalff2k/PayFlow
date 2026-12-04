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

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Config struct {
	Banks     []string
	Latency   time.Duration
	SlowDelay time.Duration
	// Profiles: per bank, a share of otherwise approved charges for unscripted approving cards
	// (4242…, simulator range 00) that this bank declines with its own code.
	Profiles map[string]Profile
	// Chargebacks: how long after an approval a range 06/07 card is disputed, how long the
	// merchant has to answer, and how long the bank takes to decide a contested case.
	ChargebackDelay time.Duration
	RespondWithin   time.Duration
	DecisionDelay   time.Duration
	// Settlement: the business period a file covers, how long after the period ends its file is
	// ready, and each bank's acquirer fee on captures in basis points.
	SettlementPeriod time.Duration
	FileDelay        time.Duration
	AcquirerFees     map[string]int64
	// Issuer state: range 08 cards are funded every PaydayCycle (from the Unix epoch, up to
	// PaydayJitter late per card); a range 09 card declines for Cooldown after its first charge.
	PaydayCycle  time.Duration
	PaydayJitter time.Duration
	Cooldown     time.Duration
	// 3DS: how long a challenge waits for its answer, and the ACS address customers are sent to.
	ChallengeTTL time.Duration
	ACSPublicURL string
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
	Card      Card         `json:"card"`
	Amount    money.Amount `json:"amount"`
	// Reference is the merchant's own id for the payment; chargeback notices echo it.
	Reference string   `json:"reference,omitempty"`
	ThreeDS   *ThreeDS `json:"three_ds,omitempty"`
}

type Card struct {
	PAN      string `json:"pan"`
	ExpMonth int    `json:"exp_month"`
	ExpYear  int    `json:"exp_year"`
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
	pan       string
	reference string
	result    ChargeResponse
	readyAt   time.Time
	reversed  bool
	requests  int
}

type capture struct {
	amount    money.Amount
	reference string
	// at is when the bank approved the charge, which decides its settlement period.
	at       time.Time
	refunded int64
	// disputed is what chargebacks took back and still hold: open cases and lost ones. A won or
	// withdrawn case gives its amount back.
	disputed int64
	// authenticated: charged with a passed 3DS challenge, so the issuer carries fraud losses.
	authenticated bool
}

// refundable is what the merchant may still give back: a refund of money a chargeback already
// returned to the customer would pay them twice.
func (c *capture) refundable() int64 { return c.amount.Minor - c.refunded - c.disputed }

type bank struct {
	name     string
	mode     string
	charges  map[string]*charge
	refunds  map[string]RefundResponse
	captures map[string]*capture
	cases    map[string]*chargebackCase
	notices  []Notice
	// refunded lists completed refunds in order, for settlement files.
	refunded []refundItem
	faults   []fault
}

type Server struct {
	cfg      Config
	now      func() time.Time
	requests *prometheus.CounterVec

	epoch   string
	started time.Time

	mu        sync.Mutex
	scripts   map[string][]string
	banks     map[string]*bank
	planned   []plannedChargeback
	synthetic map[fileKey]syntheticFile
	payouts   map[string]PayoutResponse
	failing   map[string]bool

	spent      map[string]paydaySpend
	cooldown   map[string]time.Time
	challenges map[string]*challenge

	challengeCount *prometheus.CounterVec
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
		epoch:     uuid.NewString(),
		started:   time.Now(),
		scripts:   map[string][]string{},
		banks:     map[string]*bank{},
		synthetic: map[fileKey]syntheticFile{},
		payouts:   map[string]PayoutResponse{},
		failing:   map[string]bool{},

		spent:      map[string]paydaySpend{},
		cooldown:   map[string]time.Time{},
		challenges: map[string]*challenge{},
		challengeCount: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "banksim_acs_challenges_total",
			Help: "3DS challenges by result: created, authenticated, failed.",
		}, []string{"result"}),
	}
	if s.cfg.SettlementPeriod <= 0 {
		s.cfg.SettlementPeriod = 24 * time.Hour
	}
	if s.cfg.PaydayCycle <= 0 {
		s.cfg.PaydayCycle = 15 * 24 * time.Hour
	}
	if s.cfg.ChallengeTTL <= 0 {
		s.cfg.ChallengeTTL = 10 * time.Minute
	}
	for _, name := range cfg.Banks {
		s.banks[name] = &bank{
			name: name, mode: ModeNormal, charges: map[string]*charge{}, refunds: map[string]RefundResponse{},
			captures: map[string]*capture{}, cases: map[string]*chargebackCase{},
		}
	}
	reg.MustRegister(s.requests, s.challengeCount)
	return s
}

func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /banks/{bank}/v1/charges", s.charge)
	mux.HandleFunc("GET /banks/{bank}/v1/charges/{attempt_id}", s.getCharge)
	mux.HandleFunc("POST /banks/{bank}/v1/reversals", s.reverse)
	mux.HandleFunc("POST /banks/{bank}/v1/refunds", s.refund)
	// The PAN goes in the body, never in a URL that access logs would keep.
	mux.HandleFunc("PUT /v1/test/cards/script", s.setScript)
	mux.HandleFunc("POST /v1/test/cards/charges", s.cardCharges)
	mux.HandleFunc("GET /v1/test/banks", s.listBanks)
	mux.HandleFunc("GET /v1/test/captures", s.listCaptures)
	mux.HandleFunc("PUT /v1/test/banks/{bank}/mode", s.setMode)
	s.chargebackRoutes(mux)
	s.settlementRoutes(mux)
	s.issuerRoutes(mux)
}

// Published test PANs.
var panOutcomes = map[string]string{
	"4242424242424242": "approved",
	"4000000000009995": "insufficient_funds",
	"4000000000000002": "do_not_honor",
	"4000000000009979": "stolen_card",
}

// rangeOutcomes: the two digits after the simulator prefix choose the outcome.
var rangeOutcomes = map[string]string{
	"00": "approved",
	"01": "insufficient_funds",
	"02": "do_not_honor",
	"03": "stolen_card",
	"04": "slow",
	"05": "processing_error",
	"06": "approved", // then a fraudulent chargeback, lost when contested
	"07": "approved", // then a product_not_received chargeback, won when contested
	"08": "approved", // while the balance covers the amount: funded on payday, drained between
	"09": "approved", // after a cooldown that starts with the first, declined charge
	"10": "approved", // only with a passed 3DS challenge (the issuer requires SCA)
}

var scriptOutcomes = map[string]bool{
	"approved": true, "insufficient_funds": true, "do_not_honor": true, "stolen_card": true,
	"processing_error": true, "slow": true, "lost": true, "authentication_required": true,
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
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.AttemptID == "" || req.Card.PAN == "" || !req.Amount.IsPositive() {
		http.Error(w, "attempt_id, card and a positive amount are required", http.StatusBadRequest)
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
	c := &charge{pan: req.Card.PAN, reference: req.Reference, readyAt: s.now()}
	if b.mode == ModeDown {
		// The bank fails before reaching the issuer, so the card's script is not used.
		c.result = ChargeResponse{Status: "declined", DeclineCode: "processing_error"}
		return c, false
	}
	ch, authenticated := s.verify3DS(req)
	if req.ThreeDS != nil && !authenticated {
		c.result = ChargeResponse{Status: "declined", DeclineCode: "authentication_failed"}
		return c, false
	}
	outcome, scripted := s.nextOutcome(req.Card.PAN)
	if p, ok := s.cfg.Profiles[b.name]; ok && !scripted && outcome == "approved" && draw(b.name, req.AttemptID) < p.Rate {
		outcome = p.Code
	}
	if !scripted && outcome == "approved" {
		outcome = s.issuerOutcome(req.Card.PAN, req.Amount, authenticated)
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
		b.captures[c.result.BankRef] = &capture{amount: req.Amount, reference: req.Reference, at: c.readyAt, authenticated: authenticated}
		if ch != nil {
			ch.usedBy = req.AttemptID
		}
		s.planChargeback(b, req.AttemptID, c, authenticated)
	default:
		c.result = ChargeResponse{Status: "declined", DeclineCode: outcome}
	}
	return c, false
}

// nextOutcome runs under s.mu. A scripted card answers its steps in order across all banks, one
// per new charge; the last step repeats.
func (s *Server) nextOutcome(pan string) (string, bool) {
	script, scripted := s.scripts[pan]
	if !scripted {
		return cardOutcome(pan), false
	}
	if len(script) > 1 {
		s.scripts[pan] = script[1:]
	}
	return script[0], true
}

func cardOutcome(pan string) string {
	if o, known := panOutcomes[pan]; known {
		return o
	}
	if rest, ok := strings.CutPrefix(pan, cardnum.SimulatorPrefix); ok && len(pan) == cardnum.SimulatorPANLength && cardnum.Valid(pan) {
		if o, known := rangeOutcomes[rest[:2]]; known {
			return o
		}
	}
	return "do_not_honor"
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
		result = decideRefund(b, req, s.now())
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
func decideRefund(b *bank, req RefundRequest, now time.Time) RefundResponse {
	c, ok := b.captures[req.BankRef]
	if !ok || !req.Amount.IsPositive() || req.Amount.Currency != c.amount.Currency ||
		req.Amount.Minor > c.amount.Minor-c.refunded {
		return RefundResponse{Status: "failed", FailureCode: "invalid_refund"}
	}
	if req.Amount.Minor > c.refundable() {
		return RefundResponse{Status: "failed", FailureCode: "charged_back"}
	}
	c.refunded += req.Amount.Minor
	b.refunded = append(b.refunded, refundItem{id: req.RefundID, reference: c.reference, amount: req.Amount, at: now})
	return RefundResponse{Status: "completed", BankRef: "rf_" + uuid.NewString()}
}

// setScript makes the card answer the listed outcomes in order, one per new charge on any bank;
// the last one repeats. A repeated attempt_id is served from the stored result and does not use a
// step.
func (s *Server) setScript(w http.ResponseWriter, r *http.Request) {
	var body struct {
		PAN      string   `json:"pan"`
		Outcomes []string `json:"outcomes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.PAN == "" || len(body.Outcomes) == 0 {
		http.Error(w, "pan and outcomes are required", http.StatusBadRequest)
		return
	}
	for _, o := range body.Outcomes {
		if !scriptOutcomes[o] {
			http.Error(w, "unknown outcome "+o, http.StatusBadRequest)
			return
		}
	}
	s.mu.Lock()
	s.scripts[body.PAN] = body.Outcomes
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

// cardCharges lists every charge the banks hold for a card, so a test can count real charges.
func (s *Server) cardCharges(w http.ResponseWriter, r *http.Request) {
	var body struct {
		PAN string `json:"pan"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.PAN == "" {
		http.Error(w, "pan is required", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	out := []CardCharge{}
	for name, b := range s.banks {
		for id, c := range b.charges {
			if c.pan == body.PAN {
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

// Capture is a charge the bank approved and did not reverse, as the invariants checker sees it.
type Capture struct {
	Bank      string       `json:"bank"`
	BankRef   string       `json:"bank_ref"`
	Reference string       `json:"reference"`
	Amount    money.Amount `json:"amount"`
	Refunded  int64        `json:"refunded_minor"`
}

func (s *Server) listCaptures(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	out := []Capture{}
	for name, b := range s.banks {
		for ref, c := range b.captures {
			out = append(out, Capture{Bank: name, BankRef: ref, Reference: c.reference, Amount: c.amount, Refunded: c.refunded})
		}
	}
	s.mu.Unlock()
	slices.SortFunc(out, func(a, b Capture) int { return cmp.Compare(a.Reference+a.BankRef, b.Reference+b.BankRef) })
	// The captures live in memory: a restarted bank-sim knows only what was charged since started.
	writeJSON(w, map[string]any{"captures": out, "started": s.started})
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
