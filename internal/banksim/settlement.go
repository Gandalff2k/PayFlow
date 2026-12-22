package banksim

import (
	"cmp"
	"encoding/binary"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const (
	LineCapture    = "capture"
	LineRefund     = "refund"
	LineChargeback = "chargeback"
	LineTotal      = "total"

	PayoutPaid   = "paid"
	PayoutFailed = "failed"
)

// FileColumns is the second record of every settlement file; the first one names the file.
var FileColumns = []string{"type", "reference", "item_ref", "currency", "gross_minor", "fee_minor", "net_minor", "booked_at"}

// ParseAcquirerFees reads "bank_a=150;bank_b=120" (basis points on captures).
func ParseAcquirerFees(spec string) (map[string]int64, error) {
	out := map[string]int64{}
	if strings.TrimSpace(spec) == "" {
		return out, nil
	}
	for item := range strings.SplitSeq(spec, ";") {
		name, bps, ok := strings.Cut(strings.TrimSpace(item), "=")
		n, err := strconv.ParseInt(bps, 10, 64)
		if !ok || err != nil || n < 0 || n > 10_000 {
			return nil, fmt.Errorf("acquirer fee %q: want bank=bps with bps in [0, 10000]", item)
		}
		out[name] = n
	}
	return out, nil
}

type refundItem struct {
	id        string
	reference string
	amount    money.Amount
	at        time.Time
}

type fileKey struct {
	bank   string
	period int64
}

type syntheticFile struct {
	lines int
	seed  uint64
}

type fault struct {
	// period is set for faults planted on a given period and for unknown lines; the others follow
	// their payment's capture into whatever file it lands in.
	period    *int64
	drop      string
	amount    string
	delta     int64
	duplicate string
	unknown   *line
}

type line struct {
	typ       string
	reference string
	itemRef   string
	currency  money.Currency
	gross     int64
	fee       int64
	net       int64
	bookedAt  time.Time
}

func (l line) record() []string {
	return []string{
		l.typ, l.reference, l.itemRef, l.currency.Code(),
		strconv.FormatInt(l.gross, 10), strconv.FormatInt(l.fee, 10), strconv.FormatInt(l.net, 10),
		l.bookedAt.UTC().Format(time.RFC3339Nano),
	}
}

type PayoutRequest struct {
	PayoutID   string       `json:"payout_id"`
	MerchantID string       `json:"merchant_id"`
	Amount     money.Amount `json:"amount"`
}

type PayoutResponse struct {
	Status  string `json:"status"`
	RailRef string `json:"rail_ref,omitempty"`
	Code    string `json:"code,omitempty"`
}

func (s *Server) settlementRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /banks/{bank}/v1/settlement-files/{period}", s.settlementFile)
	mux.HandleFunc("POST /v1/test/settlement/faults", s.plantFaults)
	mux.HandleFunc("POST /v1/test/settlement/synthetic", s.plantSynthetic)
	mux.HandleFunc("GET /v1/test/settlement/period", s.currentPeriod)
	mux.HandleFunc("POST /v1/payouts", s.payout)
	mux.HandleFunc("PUT /v1/test/payouts/merchants/{id}", s.scriptPayouts)
}

// periodOf: period P covers [P·SettlementPeriod, (P+1)·SettlementPeriod) since the Unix epoch.
func (s *Server) periodOf(t time.Time) int64 {
	return t.UnixNano() / s.cfg.SettlementPeriod.Nanoseconds()
}

func (s *Server) periodBounds(p int64) (time.Time, time.Time) {
	start := time.Unix(0, p*s.cfg.SettlementPeriod.Nanoseconds()).UTC()
	return start, start.Add(s.cfg.SettlementPeriod)
}

// nextFile is the earliest period whose file is not ready yet.
func (s *Server) nextFile() int64 { return s.periodOf(s.now().Add(-s.cfg.FileDelay)) }

func (s *Server) fileID(bank string, p int64) string {
	return uuid.NewSHA1(uuid.MustParse(s.epoch), []byte(bank+"/"+strconv.FormatInt(p, 10))).String()
}

func (s *Server) settlementFile(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("bank")
	p, err := strconv.ParseInt(r.PathValue("period"), 10, 64)
	if err != nil || p < 0 {
		http.Error(w, "period must be a non-negative integer", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	if syn, ok := s.synthetic[fileKey{name, p}]; ok {
		fee := s.cfg.AcquirerFees[name]
		s.mu.Unlock()
		s.streamSynthetic(w, name, p, syn, fee)
		s.requests.WithLabelValues(name, "settlement_file", "synthetic").Inc()
		return
	}
	_, b, ok := s.bankFor(w, r)
	if !ok {
		s.mu.Unlock()
		return
	}
	_, end := s.periodBounds(p)
	if s.now().Before(end.Add(s.cfg.FileDelay)) {
		s.mu.Unlock()
		writeStatus(w, http.StatusNotFound, "not_ready")
		return
	}
	s.advance()
	lines := s.fileLines(b, p)
	s.mu.Unlock()

	cw := s.startFile(w, name, p)
	totals := map[money.Currency]*line{}
	for _, l := range lines {
		_ = cw.Write(l.record())
		addTotal(totals, l)
	}
	writeTotals(cw, totals)
	cw.Flush()
	s.requests.WithLabelValues(name, "settlement_file", "ready").Inc()
}

// fileLines runs under s.mu after advance.
func (s *Server) fileLines(b *bank, p int64) []line {
	fee := s.cfg.AcquirerFees[b.name]
	var lines []line
	for _, c := range b.captures {
		if s.periodOf(c.at) == p {
			lines = append(lines, captureLine(c.reference, c.reference, c.amount, fee, c.at))
		}
	}
	for _, rf := range b.refunded {
		if s.periodOf(rf.at) == p {
			lines = append(lines, line{
				typ: LineRefund, reference: rf.reference, itemRef: rf.id, currency: rf.amount.Currency,
				gross: -rf.amount.Minor, net: -rf.amount.Minor, bookedAt: rf.at,
			})
		}
	}
	for _, cs := range b.cases {
		if cs.status == caseResolved && cs.outcome == OutcomeLost && s.periodOf(cs.resolvedAt) == p {
			lines = append(lines, line{
				typ: LineChargeback, reference: cs.reference, itemRef: cs.id, currency: cs.amount.Currency,
				gross: -cs.amount.Minor, net: -cs.amount.Minor, bookedAt: cs.resolvedAt,
			})
		}
	}
	slices.SortFunc(lines, func(a, c line) int {
		return cmp.Or(a.bookedAt.Compare(c.bookedAt), cmp.Compare(a.typ, c.typ), cmp.Compare(a.itemRef, c.itemRef))
	})
	return applyFaults(lines, b.faults, p)
}

func captureLine(reference, itemRef string, amount money.Amount, bps int64, at time.Time) line {
	fee, err := money.Fee(amount, bps, 0)
	if err != nil {
		fee = money.Zero(amount.Currency)
	}
	return line{
		typ: LineCapture, reference: reference, itemRef: itemRef, currency: amount.Currency,
		gross: amount.Minor, fee: fee.Minor, net: amount.Minor - fee.Minor, bookedAt: at,
	}
}

// applyFaults changes the file the way a faulty bank would; the totals are then summed from the
// faulty lines.
func applyFaults(lines []line, faults []fault, p int64) []line {
	out := make([]line, 0, len(lines))
	for _, l := range lines {
		keep := true
		for _, f := range faults {
			if f.period != nil && *f.period != p || l.typ != LineCapture {
				continue
			}
			switch l.itemRef {
			case f.drop:
				keep = false
			case f.amount:
				l.gross += f.delta
				l.net += f.delta
			}
		}
		if !keep {
			continue
		}
		out = append(out, l)
		for _, f := range faults {
			if (f.period == nil || *f.period == p) && l.typ == LineCapture && f.duplicate == l.itemRef {
				out = append(out, l)
			}
		}
	}
	for _, f := range faults {
		if f.unknown != nil && *f.period == p {
			out = append(out, *f.unknown)
		}
	}
	return out
}

func (s *Server) startFile(w http.ResponseWriter, bank string, p int64) *csv.Writer {
	start, end := s.periodBounds(p)
	w.Header().Set("Content-Type", "text/csv")
	cw := csv.NewWriter(w)
	_ = cw.Write([]string{s.fileID(bank, p), bank, strconv.FormatInt(p, 10), start.Format(time.RFC3339), end.Format(time.RFC3339)})
	_ = cw.Write(FileColumns)
	return cw
}

func addTotal(totals map[money.Currency]*line, l line) {
	t, ok := totals[l.currency]
	if !ok {
		t = &line{typ: LineTotal, currency: l.currency}
		totals[l.currency] = t
	}
	t.gross += l.gross
	t.fee += l.fee
	t.net += l.net
}

func writeTotals(cw *csv.Writer, totals map[money.Currency]*line) {
	currencies := make([]money.Currency, 0, len(totals))
	for c := range totals {
		currencies = append(currencies, c)
	}
	slices.SortFunc(currencies, func(a, b money.Currency) int { return cmp.Compare(a.Code(), b.Code()) })
	for _, c := range currencies {
		t := totals[c]
		_ = cw.Write([]string{LineTotal, "", "", c.Code(), strconv.FormatInt(t.gross, 10), strconv.FormatInt(t.fee, 10), strconv.FormatInt(t.net, 10), ""})
	}
}

// streamSynthetic writes random captures as it generates them, so a large file never sits in
// memory on either side.
func (s *Server) streamSynthetic(w http.ResponseWriter, bank string, p int64, syn syntheticFile, bps int64) {
	cw := s.startFile(w, bank, p)
	start, _ := s.periodBounds(p)
	rng := rand.New(rand.NewPCG(syn.seed, uint64(p))) //nolint:gosec // seeded on purpose: every download of a file is the same
	usd := money.MustCurrency("USD")
	totals := map[money.Currency]*line{}
	for i := range syn.lines {
		var id uuid.UUID
		binary.BigEndian.PutUint64(id[:8], rng.Uint64())
		binary.BigEndian.PutUint64(id[8:], rng.Uint64())
		id[6] = (id[6] & 0x0f) | 0x40
		id[8] = (id[8] & 0x3f) | 0x80
		l := captureLine(id.String(), id.String(), money.New(100+rng.Int64N(100_000), usd), bps, start.Add(time.Duration(i)*time.Millisecond))
		if err := cw.Write(l.record()); err != nil {
			return
		}
		addTotal(totals, l)
		if i%1000 == 999 {
			cw.Flush()
		}
	}
	writeTotals(cw, totals)
	cw.Flush()
}

func (s *Server) plantFaults(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Bank   string `json:"bank"`
		Period *int64 `json:"period"`
		Faults []struct {
			Drop       string `json:"drop"`
			Amount     string `json:"amount"`
			DeltaMinor int64  `json:"delta_minor"`
			Duplicate  string `json:"duplicate"`
			Unknown    *struct {
				Currency   money.Currency `json:"currency"`
				GrossMinor int64          `json:"gross_minor"`
			} `json:"unknown"`
		} `json:"faults"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Faults) == 0 {
		http.Error(w, "bank and faults are required", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.banks[req.Bank]
	if !ok {
		http.Error(w, "unknown bank "+req.Bank, http.StatusNotFound)
		return
	}
	next := s.nextFile()
	unknownRefs := []string{}
	planted := make([]fault, 0, len(req.Faults))
	for _, f := range req.Faults {
		pf := fault{period: req.Period, drop: f.Drop, amount: f.Amount, delta: f.DeltaMinor, duplicate: f.Duplicate}
		if f.Unknown != nil {
			if f.Unknown.Currency.IsZero() || f.Unknown.GrossMinor <= 0 {
				http.Error(w, "unknown needs a currency and a positive gross_minor", http.StatusBadRequest)
				return
			}
			p := cmp.Or(req.Period, &next)
			_, end := s.periodBounds(*p)
			ref := uuid.NewString()
			l := captureLine(ref, ref, money.New(f.Unknown.GrossMinor, f.Unknown.Currency), s.cfg.AcquirerFees[b.name], end.Add(-time.Millisecond))
			pf.period, pf.unknown = p, &l
			unknownRefs = append(unknownRefs, ref)
		}
		planted = append(planted, pf)
	}
	b.faults = append(b.faults, planted...)
	out := map[string]any{"next_period": next, "unknown_refs": unknownRefs}
	if req.Period != nil {
		out["period"] = *req.Period
	}
	writeJSON(w, out)
}

func (s *Server) plantSynthetic(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Bank   string `json:"bank"`
		Period int64  `json:"period"`
		Lines  int    `json:"lines"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Bank == "" || req.Period < 0 || req.Lines < 1 {
		http.Error(w, "bank, a non-negative period and lines > 0 are required", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.synthetic[fileKey{req.Bank, req.Period}] = syntheticFile{lines: req.Lines, seed: rand.Uint64()} //nolint:gosec // a test file id seed, not a secret
	id := s.fileID(req.Bank, req.Period)
	s.mu.Unlock()
	writeJSON(w, map[string]any{"file_id": id, "bank": req.Bank, "period": req.Period, "lines": req.Lines})
}

// currentPeriod lets tests and the console see the simulator's clock in periods.
func (s *Server) currentPeriod(w http.ResponseWriter, _ *http.Request) {
	now := s.now()
	p := s.periodOf(now)
	_, end := s.periodBounds(p)
	writeJSON(w, map[string]any{
		"period": p, "period_end": end, "next_file": s.nextFile(),
		"settlement_period": s.cfg.SettlementPeriod.String(), "file_delay": s.cfg.FileDelay.String(),
	})
}

// payout is the payout rail: idempotent per payout_id, and failing for scripted merchants.
func (s *Server) payout(w http.ResponseWriter, r *http.Request) {
	var req PayoutRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.PayoutID == "" || req.MerchantID == "" || !req.Amount.IsPositive() {
		http.Error(w, "payout_id, merchant_id and a positive amount are required", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	result, seen := s.payouts[req.PayoutID]
	if !seen {
		result = PayoutResponse{Status: PayoutPaid, RailRef: "po_" + uuid.NewString()}
		if s.failing[req.MerchantID] {
			result = PayoutResponse{Status: PayoutFailed, Code: "account_closed"}
		}
		s.payouts[req.PayoutID] = result
	}
	s.mu.Unlock()
	if !sleep(r, s.cfg.Latency) {
		return
	}
	s.requests.WithLabelValues("rail", "payout", result.Status).Inc()
	writeJSON(w, result)
}

func (s *Server) scriptPayouts(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Fail bool `json:"fail"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "fail is required", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	if body.Fail {
		s.failing[r.PathValue("id")] = true
	} else {
		delete(s.failing, r.PathValue("id"))
	}
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}
