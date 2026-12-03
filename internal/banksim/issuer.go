package banksim

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/cardnum"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

// Simulator ranges whose answer depends on the issuer's state rather than on the PAN alone.
const (
	rangePayday   = "08"
	rangeCooldown = "09"
	rangeSCA      = "10"
)

const (
	ChallengePending       = "pending"
	ChallengeAuthenticated = "authenticated"
	ChallengeFailed        = "failed"
	ChallengeExpired       = "expired"
)

type ThreeDS struct {
	ChallengeID string `json:"challenge_id"`
}

func simRange(pan string) string {
	rest, ok := strings.CutPrefix(pan, cardnum.SimulatorPrefix)
	if !ok || len(pan) != cardnum.SimulatorPANLength {
		return ""
	}
	return rest[:2]
}

// paydayCard is what a range 08 card's PAN decides: its income, how much of it the customer
// spends elsewhere by the end of a cycle (per mille), and how late its payday comes.
type paydayCard struct {
	income      int64
	spentPerMil int64
	jitter      time.Duration
}

func (s *Server) paydayCardOf(pan string) paydayCard {
	h := fnv.New64a()
	_, _ = h.Write([]byte(pan))
	v := h.Sum64()
	c := paydayCard{
		income:      2000 + int64(v%6001),
		spentPerMil: 700 + int64((v>>16)%301),
	}
	if (v>>32)%10 == 0 {
		// About one card in ten earns less than a typical plan costs and never recovers.
		c.income = 300 + int64((v>>8)%901)
	}
	if s.cfg.PaydayJitter > 0 {
		c.jitter = time.Duration(int64(v>>40) % int64(s.cfg.PaydayJitter)) //nolint:gosec // v>>40 has 24 bits
	}
	return c
}

// cycle returns the index of the payday cycle t falls in and when that cycle's payday was.
func (s *Server) cycle(c paydayCard, t time.Time) (int64, time.Time) {
	since := t.Add(-c.jitter).UnixNano()
	k := since / int64(s.cfg.PaydayCycle)
	if since < 0 && since%int64(s.cfg.PaydayCycle) != 0 {
		k--
	}
	return k, time.Unix(0, k*int64(s.cfg.PaydayCycle)).Add(c.jitter)
}

type paydaySpend struct {
	cycle int64
	minor int64
}

// balance runs under s.mu: the income, minus what the customer spent elsewhere so far this cycle
// (linearly), minus what was charged here this cycle.
func (s *Server) balance(pan string, now time.Time) (minor int64, nextPayday time.Time) {
	c := s.paydayCardOf(pan)
	k, payday := s.cycle(c, now)
	elapsed := now.Sub(payday).Milliseconds()
	drained := c.income * c.spentPerMil * elapsed / (1000 * s.cfg.PaydayCycle.Milliseconds())
	minor = c.income - drained
	if sp, ok := s.spent[pan]; ok && sp.cycle == k {
		minor -= sp.minor
	}
	return max(minor, 0), payday.Add(s.cfg.PaydayCycle)
}

// issuerOutcome runs under s.mu, for a charge the card's own outcome would approve: the issuer
// may still decline it by its state. It also records what an approval changes.
func (s *Server) issuerOutcome(pan string, amount money.Amount, authenticated bool) string {
	now := s.now()
	switch simRange(pan) {
	case rangePayday:
		bal, _ := s.balance(pan, now)
		if amount.Minor > bal {
			return "insufficient_funds"
		}
		k, _ := s.cycle(s.paydayCardOf(pan), now)
		sp := s.spent[pan]
		if sp.cycle != k {
			sp = paydaySpend{cycle: k}
		}
		sp.minor += amount.Minor
		s.spent[pan] = sp
	case rangeCooldown:
		first, seen := s.cooldown[pan]
		if !seen {
			s.cooldown[pan] = now
			return "do_not_honor"
		}
		if now.Before(first.Add(s.cfg.Cooldown)) {
			return "do_not_honor"
		}
	case rangeSCA:
		if !authenticated {
			return "authentication_required"
		}
	}
	return "approved"
}

type challenge struct {
	id        string
	pan       string
	amount    money.Amount
	merchant  string
	otp       string
	status    string
	expiresAt time.Time
	// usedBy is the attempt an approved charge made with it; another attempt may not reuse it.
	usedBy string
}

// statusAt runs under s.mu.
func (c *challenge) statusAt(now time.Time) string {
	if c.status == ChallengePending && !now.Before(c.expiresAt) {
		return ChallengeExpired
	}
	return c.status
}

// verify3DS runs under s.mu: the challenge must be authenticated, for this card and amount, and
// not already behind another approved charge.
func (s *Server) verify3DS(req ChargeRequest) (*challenge, bool) {
	if req.ThreeDS == nil {
		return nil, false
	}
	c, ok := s.challenges[req.ThreeDS.ChallengeID]
	if !ok || c.statusAt(s.now()) != ChallengeAuthenticated || c.pan != req.Card.PAN || c.amount != req.Amount ||
		(c.usedBy != "" && c.usedBy != req.AttemptID) {
		return nil, false
	}
	return c, true
}

func (s *Server) issuerRoutes(mux *http.ServeMux) {
	// The PAN goes in the body, never in a URL that access logs would keep.
	mux.HandleFunc("POST /v1/test/cards/balance", s.cardBalance)
	mux.HandleFunc("POST /acs/v1/challenges", s.createChallenge)
	mux.HandleFunc("GET /acs/v1/challenges/{id}", s.getChallenge)
	mux.HandleFunc("POST /acs/v1/challenges/{id}/answer", s.answerChallenge)
	mux.HandleFunc("GET /v1/test/acs/challenges/{id}/otp", s.challengeOTP)
}

func (s *Server) cardBalance(w http.ResponseWriter, r *http.Request) {
	var body struct {
		PAN string `json:"pan"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || simRange(body.PAN) != rangePayday {
		http.Error(w, "pan of a payday card (range 08) is required", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	bal, next := s.balance(body.PAN, s.now())
	income := s.paydayCardOf(body.PAN).income
	s.mu.Unlock()
	writeJSON(w, map[string]any{"balance_minor": bal, "income_minor": income, "next_payday": next})
}

type ChallengeRequest struct {
	PAN        string       `json:"pan"`
	Amount     money.Amount `json:"amount"`
	MerchantID string       `json:"merchant_id"`
}

type ChallengeResponse struct {
	ChallengeID  string    `json:"challenge_id"`
	ChallengeURL string    `json:"challenge_url"`
	Status       string    `json:"status"`
	ExpiresAt    time.Time `json:"expires_at"`
}

func (s *Server) createChallenge(w http.ResponseWriter, r *http.Request) {
	var req ChallengeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.PAN == "" || !req.Amount.IsPositive() {
		http.Error(w, "pan and a positive amount are required", http.StatusBadRequest)
		return
	}
	id := uuid.New()
	c := &challenge{
		id: id.String(), pan: req.PAN, amount: req.Amount, merchant: req.MerchantID,
		otp:    fmt.Sprintf("%06d", binary.BigEndian.Uint32(id[12:])%1_000_000),
		status: ChallengePending,
	}
	s.mu.Lock()
	c.expiresAt = s.now().Add(s.cfg.ChallengeTTL)
	s.challenges[c.id] = c
	s.mu.Unlock()
	s.challengeCount.WithLabelValues("created").Inc()
	w.WriteHeader(http.StatusCreated)
	writeJSON(w, s.challengeView(c, ChallengePending))
}

func (s *Server) challengeView(c *challenge, status string) ChallengeResponse {
	return ChallengeResponse{
		ChallengeID: c.id, ChallengeURL: s.cfg.ACSPublicURL + "/acs/v1/challenges/" + c.id,
		Status: status, ExpiresAt: c.expiresAt,
	}
}

func (s *Server) getChallenge(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	c, ok := s.challenges[r.PathValue("id")]
	var view ChallengeResponse
	if ok {
		view = s.challengeView(c, c.statusAt(s.now()))
	}
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, view)
}

// answerChallenge takes one answer: the right code authenticates, anything else fails it. A
// repeated answer gets the result of the first.
func (s *Server) answerChallenge(w http.ResponseWriter, r *http.Request) {
	var body struct {
		OTP string `json:"otp"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "otp is required", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	c, ok := s.challenges[r.PathValue("id")]
	var (
		view     ChallengeResponse
		answered bool
	)
	if ok {
		if c.statusAt(s.now()) == ChallengePending {
			answered = true
			c.status = ChallengeFailed
			if body.OTP == c.otp {
				c.status = ChallengeAuthenticated
			}
		}
		view = s.challengeView(c, c.statusAt(s.now()))
	}
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	if answered {
		s.challengeCount.WithLabelValues(view.Status).Inc()
	}
	writeJSON(w, view)
}

// challengeOTP is the code the cardholder got by SMS. Only a customer with the phone reads it.
func (s *Server) challengeOTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	c, ok := s.challenges[r.PathValue("id")]
	var otp string
	if ok {
		otp = c.otp
	}
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, map[string]string{"otp": otp})
}
