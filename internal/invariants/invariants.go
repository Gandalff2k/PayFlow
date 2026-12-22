// Package invariants checks, after a run, what must hold whatever failed during it: no customer
// charged twice, a balanced ledger, payments and the bank agreeing, nothing stuck, every outbox
// drained. It reads the services' databases and bank-sim's test API directly; it is a test tool
// like fraudreport, never a service.
package invariants

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Gandalff2k/PayFlow/internal/banksim"
)

type Config struct {
	Payments *pgxpool.Pool
	Ledger   *pgxpool.Pool
	// Outboxes are the databases whose outbox must drain, by service name.
	Outboxes map[string]*pgxpool.Pool
	BankSim  string
	// StuckAfter: a payment still processing or waiting for 3DS this long after its last event is
	// stuck; it is longer than the payment budget plus the whole inquiry schedule.
	StuckAfter time.Duration
	// OutboxLag: an unpublished outbox row older than this has not been relayed.
	OutboxLag time.Duration
}

// Result is one check: how many violations, and the first few ids for a look.
type Result struct {
	Check string
	Count int
	IDs   []string
}

func (r Result) OK() bool { return r.Count == 0 }

const sample = 5

func Run(ctx context.Context, cfg Config) ([]Result, error) {
	bank, err := bankCaptures(ctx, cfg.BankSim)
	if err != nil {
		return nil, err
	}
	var out []Result
	for _, check := range []func(context.Context, Config, bankState) (Result, error){
		duplicateCharges, bankAgrees, capturedArePosted, ledgerBalanced, nothingStuck,
	} {
		r, err := check(ctx, cfg, bank)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	names := make([]string, 0, len(cfg.Outboxes))
	for name := range cfg.Outboxes {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		r, err := outboxDrained(ctx, name, cfg.Outboxes[name], cfg.OutboxLag)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

type bankState struct {
	captures []banksim.Capture
	started  time.Time
}

func bankCaptures(ctx context.Context, base string) (bankState, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/v1/test/captures", nil)
	if err != nil {
		return bankState{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return bankState{}, fmt.Errorf("bank-sim captures: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return bankState{}, fmt.Errorf("bank-sim captures: HTTP %d", resp.StatusCode)
	}
	var body struct {
		Captures []banksim.Capture `json:"captures"`
		Started  time.Time         `json:"started"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return bankState{}, fmt.Errorf("bank-sim captures: %w", err)
	}
	return bankState{captures: body.Captures, started: body.Started}, nil
}

// duplicateCharges: more than one live capture for one payment, at any banks. A reversed
// charge is not live.
func duplicateCharges(_ context.Context, _ Config, bank bankState) (Result, error) {
	r := Result{Check: "no payment captured twice at the banks"}
	seen := map[string]int{}
	for _, c := range bank.captures {
		seen[c.Reference]++
	}
	for ref, n := range seen {
		if n > 1 {
			r.add(ref)
		}
	}
	return r, nil
}

// bankAgrees: every live capture belongs to a payment that payments says was charged, and every
// charged payment has a live capture. A payment created before bank-sim last started is not
// expected at the bank: bank-sim keeps its captures in memory.
func bankAgrees(ctx context.Context, cfg Config, bank bankState) (Result, error) {
	r := Result{Check: "bank captures and charged payments match"}
	charged, err := chargedPayments(ctx, cfg.Payments)
	if err != nil {
		return r, err
	}
	atBank := map[string]bool{}
	for _, c := range bank.captures {
		atBank[c.Reference] = true
		if !isCharged(charged, c.Reference) {
			r.add("bank-only " + c.Reference)
		}
	}
	for id, created := range charged {
		if !atBank[id] && !created.Before(bank.started) {
			r.add("payments-only " + id)
		}
	}
	return r, nil
}

func isCharged(charged map[string]time.Time, id string) bool {
	_, ok := charged[id]
	return ok
}

func chargedPayments(ctx context.Context, pool *pgxpool.Pool) (map[string]time.Time, error) {
	rows, err := pool.Query(ctx, `
		SELECT id::text, created_at FROM payment_view WHERE status IN ('captured', 'partially_refunded', 'refunded')`)
	if err != nil {
		return nil, fmt.Errorf("charged payments: %w", err)
	}
	out := map[string]time.Time{}
	var id string
	var created time.Time
	_, err = pgx.ForEachRow(rows, []any{&id, &created}, func() error {
		out[id] = created
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("charged payments: %w", err)
	}
	return out, nil
}

// capturedArePosted: the ledger booked every charged payment once, and nothing else.
func capturedArePosted(ctx context.Context, cfg Config, _ bankState) (Result, error) {
	r := Result{Check: "every charged payment posted once in the ledger"}
	charged, err := chargedPayments(ctx, cfg.Payments)
	if err != nil {
		return r, err
	}
	rows, err := cfg.Ledger.Query(ctx, `SELECT payment_id::text, count(*) FROM postings WHERE kind = 'payment_captured' GROUP BY payment_id`)
	if err != nil {
		return r, fmt.Errorf("ledger captures: %w", err)
	}
	type posted struct {
		ID    string
		Count int
	}
	all, err := pgx.CollectRows(rows, pgx.RowToStructByPos[posted])
	if err != nil {
		return r, fmt.Errorf("ledger captures: %w", err)
	}
	inLedger := map[string]bool{}
	for _, p := range all {
		inLedger[p.ID] = true
		switch {
		case p.Count > 1:
			r.add("posted twice " + p.ID)
		case !isCharged(charged, p.ID):
			r.add("ledger-only " + p.ID)
		}
	}
	for id := range charged {
		if !inLedger[id] {
			r.add("not posted " + id)
		}
	}
	return r, nil
}

func ledgerBalanced(ctx context.Context, cfg Config, _ bankState) (Result, error) {
	r := Result{Check: "ledger entries sum to zero per currency"}
	rows, err := cfg.Ledger.Query(ctx, `SELECT currency, sum(amount_minor)::bigint FROM entries GROUP BY currency HAVING sum(amount_minor) <> 0`)
	if err != nil {
		return r, fmt.Errorf("ledger balance: %w", err)
	}
	type off struct {
		Currency string
		Sum      int64
	}
	offs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[off])
	if err != nil {
		return r, fmt.Errorf("ledger balance: %w", err)
	}
	for _, o := range offs {
		r.add(fmt.Sprintf("%s %+d", o.Currency, o.Sum))
	}
	return r, nil
}

func nothingStuck(ctx context.Context, cfg Config, _ bankState) (Result, error) {
	r := Result{Check: "no payment stuck processing or waiting for 3DS"}
	rows, err := cfg.Payments.Query(ctx, `
		SELECT v.id, v.status FROM payment_view v
		WHERE (v.status = 'processing' AND v.updated_at < now() - $1 * interval '1 millisecond')
		   OR (v.status = 'requires_action' AND EXISTS (
		          SELECT 1 FROM auth_checks c WHERE c.payment_id = v.id AND c.due_at < now() - $1 * interval '1 millisecond'))
		ORDER BY v.id`, cfg.StuckAfter.Milliseconds())
	if err != nil {
		return r, fmt.Errorf("stuck payments: %w", err)
	}
	type stuck struct {
		ID     uuid.UUID
		Status string
	}
	all, err := pgx.CollectRows(rows, pgx.RowToStructByPos[stuck])
	if err != nil {
		return r, fmt.Errorf("stuck payments: %w", err)
	}
	for _, s := range all {
		r.add(s.Status + " " + s.ID.String())
	}
	return r, nil
}

func outboxDrained(ctx context.Context, name string, pool *pgxpool.Pool, lag time.Duration) (Result, error) {
	r := Result{Check: name + " outbox drained"}
	var n int
	var oldest *int64
	err := pool.QueryRow(ctx, `
		SELECT count(*), min(id) FROM outbox WHERE published_at IS NULL AND created_at < now() - $1 * interval '1 millisecond'`,
		lag.Milliseconds()).Scan(&n, &oldest)
	if err != nil {
		return r, fmt.Errorf("%s outbox: %w", name, err)
	}
	r.Count = n
	if oldest != nil {
		r.IDs = []string{fmt.Sprintf("oldest outbox id %d", *oldest)}
	}
	return r, nil
}

func (r *Result) add(id string) {
	r.Count++
	if len(r.IDs) < sample {
		r.IDs = append(r.IDs, id)
	}
}
