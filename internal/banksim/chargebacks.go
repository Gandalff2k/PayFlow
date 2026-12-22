package banksim

import (
	"cmp"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const (
	NoticeOpened    = "opened"
	NoticeResolved  = "resolved"
	NoticeWithdrawn = "withdrawn"

	OutcomeWon  = "won"
	OutcomeLost = "lost"

	ActionContest = "contest"
	ActionAccept  = "accept"
)

var chargebackReasons = map[string]bool{
	"fraudulent": true, "product_not_received": true, "duplicate": true, "subscription_canceled": true, "general": true,
}

// rangeChargebacks: simulator outcome digits whose approved charges are disputed later.
var rangeChargebacks = map[string]struct{ reason, contested string }{
	"06": {"fraudulent", OutcomeLost},
	"07": {"product_not_received", OutcomeWon},
}

type Notice struct {
	Seq       int           `json:"seq"`
	Type      string        `json:"type"`
	CaseID    string        `json:"case_id"`
	AttemptID string        `json:"attempt_id,omitempty"`
	Reference string        `json:"reference,omitempty"`
	Amount    *money.Amount `json:"amount,omitempty"`
	Reason    string        `json:"reason,omitempty"`
	RespondBy *time.Time    `json:"respond_by,omitempty"`
	Outcome   string        `json:"outcome,omitempty"`
}

type Feed struct {
	Epoch   string   `json:"epoch"`
	Notices []Notice `json:"notices"`
}

type caseStatus string

const (
	caseOpen        caseStatus = "open"
	caseUnderReview caseStatus = "under_review"
	caseResolved    caseStatus = "resolved"
	caseWithdrawn   caseStatus = "withdrawn"
)

type chargebackCase struct {
	id        string
	attemptID string
	reference string
	amount    money.Amount
	reason    string
	contested string // outcome if the merchant contests
	respondBy time.Time
	status    caseStatus
	response  string
	decideAt  time.Time
	outcome   string
	// resolvedAt is when the bank decided, not when someone looked: a lost case's settlement
	// period must not depend on when the feed was read.
	resolvedAt time.Time
}

type plannedChargeback struct {
	bank      *bank
	attemptID string
	reason    string
	contested string
	dueAt     time.Time
}

func (s *Server) chargebackRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /banks/{bank}/v1/disputes/notices", s.notices)
	mux.HandleFunc("POST /banks/{bank}/v1/disputes/{case_id}/response", s.respond)
	mux.HandleFunc("POST /v1/test/chargebacks", s.openChargeback)
	mux.HandleFunc("POST /v1/test/chargebacks/{case_id}/withdraw", s.withdraw)
}

// planChargeback runs under s.mu when a charge is approved.
func (s *Server) planChargeback(b *bank, attemptID string, c *charge, authenticated bool) {
	rest, ok := strings.CutPrefix(c.pan, cardnum.SimulatorPrefix)
	if !ok || len(c.pan) != cardnum.SimulatorPANLength {
		return
	}
	plan, ok := rangeChargebacks[rest[:2]]
	if !ok || (authenticated && plan.reason == "fraudulent") {
		// Liability shift: after 3DS the cardholder cannot claim they did not pay.
		return
	}
	s.planned = append(s.planned, plannedChargeback{
		bank: b, attemptID: attemptID, reason: plan.reason, contested: plan.contested,
		dueAt: c.readyAt.Add(s.cfg.ChargebackDelay),
	})
}

// advance runs under s.mu. Time-driven changes happen lazily, when someone looks: planned
// chargebacks open, missed deadlines and finished reviews resolve.
func (s *Server) advance() {
	now := s.now()
	slices.SortStableFunc(s.planned, func(a, b plannedChargeback) int { return a.dueAt.Compare(b.dueAt) })
	keep := s.planned[:0]
	for _, p := range s.planned {
		if p.dueAt.After(now) {
			keep = append(keep, p)
			continue
		}
		c := p.bank.charges[p.attemptID]
		if c == nil || c.reversed {
			continue
		}
		amount, ok := remaining(p.bank, c)
		if !ok {
			continue // fully refunded: nothing left to dispute
		}
		// Opened when it was due, not when someone looked, so a case nobody read in time is still
		// lost at its own deadline.
		s.open(p.bank, p.attemptID, c, amount, p.reason, p.contested, p.dueAt, s.cfg.RespondWithin)
	}
	s.planned = keep

	for _, name := range s.cfg.Banks {
		b := s.banks[name]
		for _, cs := range b.openCases() {
			switch {
			case cs.status == caseOpen && !now.Before(cs.respondBy):
				b.resolve(cs, OutcomeLost, cs.respondBy)
			case cs.status == caseUnderReview && !now.Before(cs.decideAt):
				b.resolve(cs, cs.contested, cs.decideAt)
			}
		}
	}
}

func (b *bank) openCases() []*chargebackCase {
	var out []*chargebackCase
	for _, cs := range b.cases {
		if cs.status == caseOpen || cs.status == caseUnderReview {
			out = append(out, cs)
		}
	}
	slices.SortFunc(out, func(a, c *chargebackCase) int { return a.respondBy.Compare(c.respondBy) })
	return out
}

// remaining is what the bank still holds of the charge: its amount minus refunds and what
// chargebacks hold.
func remaining(b *bank, c *charge) (money.Amount, bool) {
	capt, ok := b.captures[c.result.BankRef]
	if !ok {
		return money.Amount{}, false
	}
	left := money.New(capt.refundable(), capt.amount.Currency)
	return left, left.IsPositive()
}

// hold moves a case's amount into or out of what its charge's chargebacks hold.
func (b *bank) hold(cs *chargebackCase, sign int64) {
	if c := b.charges[cs.attemptID]; c != nil {
		if capt, ok := b.captures[c.result.BankRef]; ok {
			capt.disputed += sign * cs.amount.Minor
		}
	}
}

func (s *Server) open(b *bank, attemptID string, c *charge, amount money.Amount, reason, contested string, at time.Time, within time.Duration) *chargebackCase {
	cs := &chargebackCase{
		id: "cb_" + uuid.NewString(), attemptID: attemptID, reference: c.reference, amount: amount,
		reason: reason, contested: contested, respondBy: at.Add(within).UTC().Truncate(time.Millisecond), status: caseOpen,
	}
	b.cases[cs.id] = cs
	b.hold(cs, +1)
	respondBy := cs.respondBy
	b.append(Notice{
		Type: NoticeOpened, CaseID: cs.id, AttemptID: attemptID, Reference: c.reference,
		Amount: &amount, Reason: reason, RespondBy: &respondBy,
	})
	return cs
}

// resolve closes a case. A won case gives the held amount back; a lost one keeps it for good.
func (b *bank) resolve(cs *chargebackCase, outcome string, at time.Time) {
	cs.status, cs.outcome, cs.resolvedAt = caseResolved, outcome, at
	if outcome == OutcomeWon {
		b.hold(cs, -1)
	}
	b.append(Notice{Type: NoticeResolved, CaseID: cs.id, Outcome: outcome})
}

func (b *bank) append(n Notice) {
	n.Seq = len(b.notices) + 1
	b.notices = append(b.notices, n)
}

func (s *Server) notices(w http.ResponseWriter, r *http.Request) {
	after, err1 := queryInt(r, "after", 0)
	limit, err2 := queryInt(r, "limit", 100)
	if err1 != nil || err2 != nil || after < 0 || limit < 1 {
		http.Error(w, "after and limit must be non-negative integers", http.StatusBadRequest)
		return
	}
	limit = min(limit, 1000)
	s.mu.Lock()
	_, b, ok := s.bankFor(w, r)
	if !ok {
		s.mu.Unlock()
		return
	}
	s.advance()
	feed := Feed{Epoch: s.epoch, Notices: []Notice{}}
	if after < len(b.notices) {
		feed.Notices = slices.Clone(b.notices[after:min(len(b.notices), after+limit)])
	}
	s.mu.Unlock()
	writeJSON(w, feed)
}

func queryInt(r *http.Request, name string, def int) (int, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	return strconv.Atoi(v)
}

type DisputeResponse struct {
	Action   string          `json:"action"`
	Evidence json.RawMessage `json:"evidence,omitempty"`
}

// respond records the merchant's answer. A repeat of the same answer is 200; a case the bank has
// already closed is 409 too_late, and its notice says how it ended.
func (s *Server) respond(w http.ResponseWriter, r *http.Request) {
	var req DisputeResponse
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || (req.Action != ActionContest && req.Action != ActionAccept) {
		http.Error(w, "action must be contest or accept", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	name, b, ok := s.bankFor(w, r)
	if !ok {
		return
	}
	s.advance()
	cs, found := b.cases[r.PathValue("case_id")]
	if !found {
		http.NotFound(w, r)
		return
	}
	switch {
	case cs.response == req.Action:
	case cs.response != "":
		writeStatus(w, http.StatusConflict, "already_responded")
		return
	case cs.status != caseOpen:
		writeStatus(w, http.StatusConflict, "too_late")
		return
	case req.Action == ActionAccept:
		cs.response = req.Action
		b.resolve(cs, OutcomeLost, s.now())
	default:
		cs.response, cs.status, cs.decideAt = req.Action, caseUnderReview, s.now().Add(s.cfg.DecisionDelay)
	}
	s.requests.WithLabelValues(name, "dispute_response", req.Action).Inc()
	writeJSON(w, map[string]string{"case_id": cs.id, "status": string(cs.status)})
}

func writeStatus(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": code}})
}

func (s *Server) openChargeback(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Bank               string        `json:"bank"`
		AttemptID          string        `json:"attempt_id"`
		Reason             string        `json:"reason"`
		Amount             *money.Amount `json:"amount"`
		OutcomeIfContested string        `json:"outcome_if_contested"`
		RespondWithin      string        `json:"respond_within"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.AttemptID == "" || !chargebackReasons[req.Reason] {
		http.Error(w, "bank, attempt_id and a known reason are required", http.StatusBadRequest)
		return
	}
	contested := cmp.Or(req.OutcomeIfContested, OutcomeWon)
	if contested != OutcomeWon && contested != OutcomeLost {
		http.Error(w, "outcome_if_contested must be won or lost", http.StatusBadRequest)
		return
	}
	within := s.cfg.RespondWithin
	if req.RespondWithin != "" {
		d, err := time.ParseDuration(req.RespondWithin)
		if err != nil || d <= 0 {
			http.Error(w, "respond_within must be a positive duration", http.StatusBadRequest)
			return
		}
		within = d
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.banks[req.Bank]
	if !ok {
		http.Error(w, "unknown bank "+req.Bank, http.StatusNotFound)
		return
	}
	s.advance()
	c, found := b.charges[req.AttemptID]
	if !found || c.reversed || c.result.Status != "approved" {
		http.Error(w, "no approved charge with this attempt_id", http.StatusUnprocessableEntity)
		return
	}
	left, ok := remaining(b, c)
	amount := left
	if req.Amount != nil {
		amount = *req.Amount
	}
	if !ok || !amount.IsPositive() || amount.Currency != left.Currency || amount.Minor > left.Minor {
		http.Error(w, "amount must be positive and at most what is left of the charge", http.StatusUnprocessableEntity)
		return
	}
	cs := s.open(b, req.AttemptID, c, amount, req.Reason, contested, s.now(), within)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]any{"case_id": cs.id, "respond_by": cs.respondBy})
}

func (s *Server) withdraw(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("case_id")
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advance()
	for _, b := range s.banks {
		cs, found := b.cases[id]
		if !found {
			continue
		}
		switch cs.status {
		case caseWithdrawn:
		case caseResolved:
			writeStatus(w, http.StatusConflict, "already_resolved")
			return
		default:
			cs.status = caseWithdrawn
			b.hold(cs, -1)
			b.append(Notice{Type: NoticeWithdrawn, CaseID: cs.id})
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	http.NotFound(w, r)
}
