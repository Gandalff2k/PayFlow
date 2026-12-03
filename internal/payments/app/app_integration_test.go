//go:build integration

package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/banksim"
	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/card/cardtest"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/testinfra"
	"github.com/Gandalff2k/PayFlow/migrations"
)

var pg *testinfra.Postgres

func TestMain(m *testing.M) {
	var err error
	if pg, err = testinfra.StartPostgres(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	pg.Stop()
	os.Exit(code)
}

type env struct {
	pool    *pgxpool.Pool
	bankURL string
	banks   map[string]app.Bank
	clients map[string]*bank.Client
	routes  bank.Routes
	cards   card.Resolver
	// reg, when set, receives the service's metrics so a test can read them.
	reg *prometheus.Registry
}

const (
	bankTimeout = 500 * time.Millisecond
	slowDelay   = time.Second
)

var bankNames = []string{"bank_a", "bank_b", "bank_c"}

func setup(t testing.TB, latency time.Duration) env {
	t.Helper()
	return setupSim(t, banksim.Config{Banks: bankNames, Latency: latency, SlowDelay: slowDelay})
}

func setupSim(t testing.TB, sim banksim.Config) env {
	t.Helper()
	_, pool := pg.NewDatabase(t, migrations.Payments())
	mux := http.NewServeMux()
	banksim.New(sim, prometheus.NewRegistry()).Routes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	var endpoints []bank.Endpoint
	for _, name := range bankNames {
		endpoints = append(endpoints, bank.Endpoint{Name: name, URL: srv.URL + "/banks/" + name})
	}
	routes, err := bank.ParseRoutes("", endpoints)
	if err != nil {
		t.Fatal(err)
	}
	e := env{pool: pool, bankURL: srv.URL, banks: map[string]app.Bank{}, routes: routes, cards: &cardtest.Vault{},
		clients: bank.NewClients(endpoints, bankTimeout, prometheus.NewRegistry())}
	for name, c := range e.clients {
		e.banks[name] = c
	}
	return e
}

var inquiries = []time.Duration{100 * time.Millisecond, 300 * time.Millisecond, 300 * time.Millisecond}

func (e env) service(banks map[string]app.Bank, lease time.Duration) *app.Service {
	return e.serviceWithBudget(banks, lease, 2*time.Second)
}

func (e env) serviceWithBudget(banks map[string]app.Bank, lease, budget time.Duration) *app.Service {
	return e.serviceWith(banks, approveAll, app.Config{IdempotencyLease: lease, PaymentBudget: budget})
}

// serviceWith fills in the routes, pricing and inquiry schedule every test shares.
func (e env) serviceWith(banks map[string]app.Bank, risk app.RiskChecker, cfg app.Config) *app.Service {
	cfg.Routes, cfg.Pricing, cfg.InquirySchedule = e.routes, domain.Pricing{BPS: 290, FixedMinor: 30}, inquiries
	if cfg.PaymentBudget == 0 {
		cfg.PaymentBudget = 2 * time.Second
	}
	if cfg.RiskTimeout == 0 {
		cfg.RiskTimeout = 50 * time.Millisecond
	}
	if cfg.VaultTimeout == 0 {
		cfg.VaultTimeout = 200 * time.Millisecond
	}
	reg := e.reg
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	return app.NewService(e.pool, banks, risk, e.cards, cfg, slog.New(slog.DiscardHandler), reg)
}

type riskFunc func(context.Context, app.RiskRequest) (domain.Risk, error)

func (f riskFunc) Check(ctx context.Context, req app.RiskRequest) (domain.Risk, error) {
	return f(ctx, req)
}

var approveAll = riskFunc(func(context.Context, app.RiskRequest) (domain.Risk, error) {
	return domain.Risk{Decision: domain.RiskApprove}, nil
})

// withBank is e.banks with one bank replaced.
func (e env) withBank(name string, b app.Bank) map[string]app.Bank {
	out := maps.Clone(e.banks)
	out[name] = b
	return out
}

func startRecovery(t *testing.T, svc *app.Service, lease time.Duration) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := svc.NewRecovery(app.RecoveryConfig{PollInterval: 20 * time.Millisecond, BatchSize: 10, Lease: lease},
		slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// script and cardCharges take the token and find the card bank-sim sees through the fake vault.
func (e env) script(t *testing.T, token string, outcomes ...string) {
	t.Helper()
	e.testCall(t, http.MethodPut, "/v1/test/cards/script", map[string]any{"pan": cardtest.PANFor(token), "outcomes": outcomes}, nil)
}

func (e env) setMode(t *testing.T, bankName, mode string) {
	t.Helper()
	e.testCall(t, http.MethodPut, "/v1/test/banks/"+bankName+"/mode", map[string]string{"mode": mode}, nil)
}

func (e env) cardCharges(t *testing.T, token string) []banksim.CardCharge {
	t.Helper()
	var out []banksim.CardCharge
	e.testCall(t, http.MethodPost, "/v1/test/cards/charges", map[string]string{"pan": cardtest.PANFor(token)}, &out)
	return out
}

func (e env) testCall(t *testing.T, method, path string, body, out any) {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, e.bankURL+path, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		t.Fatalf("%s %s: %d", method, path, resp.StatusCode)
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
}

func waitForPayment(t *testing.T, svc *app.Service, id uuid.UUID, want domain.Status) app.PaymentJSON {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		got, _, err := svc.Get(t.Context(), "m_test", id)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status == want {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("payment %s is %s, want %s: %+v", id, got.Status, want, got.Attempts)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func outboxData[T any](t *testing.T, pool *pgxpool.Pool, paymentID uuid.UUID, typ string) []T {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT payload FROM outbox WHERE key = $1 ORDER BY id`, paymentID.String())
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			t.Fatal(err)
		}
		var env contracts.Envelope
		if err := json.Unmarshal(payload, &env); err != nil {
			t.Fatal(err)
		}
		if env.Type != typ {
			continue
		}
		var v T
		if err := json.Unmarshal(env.Data, &v); err != nil {
			t.Fatal(err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func countChecks(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM bank_checks`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func usd(minor int64) money.Amount { return money.New(minor, money.USD) }

func charge(key string, minor int64, token string) app.ChargeRequest {
	return app.ChargeRequest{MerchantID: "m_test", IdempotencyKey: key, Amount: usd(minor), CardToken: token}
}

func decode[T any](t *testing.T, resp app.Response) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(resp.Body, &v); err != nil {
		t.Fatalf("decode %s: %v", resp.Body, err)
	}
	return v
}

func errorCode(t *testing.T, resp app.Response) string {
	t.Helper()
	return decode[struct {
		Error struct{ Code string } `json:"error"`
	}](t, resp).Error.Code
}

func countOutbox(t *testing.T, pool *pgxpool.Pool, paymentID uuid.UUID) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox WHERE key = $1`, paymentID.String()).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestChargeOutcomesAndReplay(t *testing.T) {
	e := setup(t, 0)
	svc := e.service(e.banks, 5*time.Second)
	ctx := t.Context()

	resp, err := svc.Charge(ctx, charge("k1", 1099, "tok_ok"))
	if err != nil {
		t.Fatal(err)
	}
	p := decode[app.PaymentJSON](t, resp)
	if resp.Status != http.StatusCreated || p.Status != domain.StatusCaptured || p.Fee == nil || *p.Fee != usd(62) {
		t.Fatalf("captured: %d %s", resp.Status, resp.Body)
	}
	if n := countOutbox(t, e.pool, p.ID); n != 1 {
		t.Fatalf("outbox rows %d, want 1 payment.captured", n)
	}

	replay, err := svc.Charge(ctx, charge("k1", 1099, "tok_ok"))
	if err != nil {
		t.Fatal(err)
	}
	if replay.Status != resp.Status || string(replay.Body) != string(resp.Body) {
		t.Fatalf("replay differs:\n%s\n%s", replay.Body, resp.Body)
	}

	reused, err := svc.Charge(ctx, charge("k1", 2000, "tok_ok"))
	if err != nil {
		t.Fatal(err)
	}
	if reused.Status != http.StatusUnprocessableEntity || errorCode(t, reused) != "idempotency_key_reused" {
		t.Fatalf("reused key: %d %s", reused.Status, reused.Body)
	}

	declined, err := svc.Charge(ctx, charge("k2", 500, "tok_stolen"))
	if err != nil {
		t.Fatal(err)
	}
	d := decode[app.PaymentJSON](t, declined)
	if declined.Status != http.StatusCreated || d.Status != domain.StatusDeclined || d.Decline == nil || d.Decline.Category != domain.DeclineHard {
		t.Fatalf("declined: %d %s", declined.Status, declined.Body)
	}

	slow, err := svc.Charge(ctx, charge("k3", 500, "tok_slow"))
	if err != nil {
		t.Fatal(err)
	}
	s := decode[app.PaymentJSON](t, slow)
	if slow.Status != http.StatusAccepted || s.Status != domain.StatusProcessing {
		t.Fatalf("timeout: %d %s", slow.Status, slow.Body)
	}
	if n := countOutbox(t, e.pool, s.ID); n != 0 {
		t.Fatalf("a payment still processing published %d events", n)
	}

	got, found, err := svc.Get(ctx, "m_test", p.ID)
	if err != nil || !found {
		t.Fatalf("get: %v %v", found, err)
	}
	if len(got.Timeline) != 5 || got.Timeline[0].Type != "PaymentCreated" || got.Timeline[1].Type != "RiskAssessed" {
		t.Fatalf("timeline: %+v", got.Timeline)
	}
	if _, found, _ := svc.Get(ctx, "someone_else", p.ID); found {
		t.Fatal("another merchant can read the payment")
	}
	list, err := svc.List(ctx, "m_test", "", nil, 10)
	if err != nil || len(list) != 3 || list[0].ID != s.ID {
		t.Fatalf("list newest first: %+v %v", list, err)
	}
}

func TestSameKeyConcurrently(t *testing.T) {
	e := setup(t, 300*time.Millisecond)
	svc := e.service(e.banks, 5*time.Second)

	const n = 8
	var wg sync.WaitGroup
	results := make(chan app.Response, n)
	for range n {
		wg.Go(func() {
			resp, err := svc.Charge(t.Context(), charge("same", 1000, "tok_ok"))
			if err != nil {
				t.Error(err)
				return
			}
			results <- resp
		})
	}
	wg.Wait()
	close(results)

	created, inProgress := 0, 0
	for r := range results {
		switch {
		case r.Status == http.StatusCreated:
			created++
		case r.Status == http.StatusConflict && errorCode(t, r) == "request_in_progress":
			inProgress++
		default:
			t.Fatalf("unexpected %d %s", r.Status, r.Body)
		}
	}
	// Late arrivals get the replay (also 201); the point is exactly one payment exists.
	var payments int
	if err := e.pool.QueryRow(t.Context(), `SELECT count(*) FROM payment_view`).Scan(&payments); err != nil {
		t.Fatal(err)
	}
	if payments != 1 || created+inProgress != n || created == 0 {
		t.Fatalf("payments %d, created %d, in progress %d", payments, created, inProgress)
	}
}

// crashingBank calls the real bank, then loses the answer, like a process killed right after the
// bank responded.
type crashingBank struct{ *bank.Client }

var errCrash = errors.New("process died")

func (c crashingBank) Charge(ctx context.Context, attemptID, paymentID uuid.UUID, cd card.Card, amount money.Amount, threeDS string) (bank.ChargeResult, error) {
	if _, err := c.Client.Charge(ctx, attemptID, paymentID, cd, amount, threeDS); err != nil {
		return bank.ChargeResult{}, err
	}
	return bank.ChargeResult{}, errCrash
}

func TestResumeAfterCrashChargesOnce(t *testing.T) {
	e := setup(t, 0)
	lease := 300 * time.Millisecond
	req := charge("crash", 1000, "tok_ok")

	if _, err := e.service(e.withBank("bank_a", crashingBank{e.clients["bank_a"]}), lease).Charge(t.Context(), req); !errors.Is(err, errCrash) {
		t.Fatalf("want the crash, got %v", err)
	}

	healthy := e.service(e.banks, lease)
	early, err := healthy.Charge(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if early.Status != http.StatusConflict {
		t.Fatalf("within the lease: %d %s", early.Status, early.Body)
	}

	time.Sleep(lease + 100*time.Millisecond)
	resp, err := healthy.Charge(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	p := decode[app.PaymentJSON](t, resp)
	if resp.Status != http.StatusCreated || p.Status != domain.StatusCaptured {
		t.Fatalf("resumed: %d %s", resp.Status, resp.Body)
	}

	got, _, err := healthy.Get(t.Context(), "m_test", p.ID)
	if err != nil {
		t.Fatal(err)
	}
	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, e.bankURL+"/banks/bank_a/v1/charges/"+got.Attempts[0].ID.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	r, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Body.Close() }()
	var charged struct {
		Status   string `json:"status"`
		Requests int    `json:"requests"`
	}
	if err := json.NewDecoder(r.Body).Decode(&charged); err != nil {
		t.Fatal(err)
	}
	if charged.Requests != 2 || charged.Status != "approved" {
		t.Fatalf("bank saw %+v; want the same attempt asked twice and charged once", charged)
	}
}

func TestRefunds(t *testing.T) {
	e := setup(t, 0)
	svc := e.service(e.banks, 5*time.Second)
	ctx := t.Context()
	paid, err := svc.Charge(ctx, charge("pay", 1000, "tok_ok"))
	if err != nil {
		t.Fatal(err)
	}
	p := decode[app.PaymentJSON](t, paid)
	refund := func(key string, minor int64, currency money.Currency) app.Response {
		t.Helper()
		req := app.RefundRequest{MerchantID: "m_test", IdempotencyKey: key, PaymentID: p.ID}
		if minor > 0 {
			a := money.New(minor, currency)
			req.Amount = &a
		}
		resp, refundErr := svc.Refund(ctx, req)
		if refundErr != nil {
			t.Fatal(refundErr)
		}
		return resp
	}

	half := refund("r1", 400, money.USD)
	if r := decode[app.RefundJSON](t, half); half.Status != http.StatusCreated || r.Status != domain.RefundStatusCompleted {
		t.Fatalf("partial: %d %s", half.Status, half.Body)
	}
	if again := refund("r1", 400, money.USD); string(again.Body) != string(half.Body) {
		t.Fatalf("refund replay: %s", again.Body)
	}
	if over := refund("r2", 601, money.USD); over.Status != http.StatusUnprocessableEntity || errorCode(t, over) != "refund_exceeds_captured" {
		t.Fatalf("over: %d %s", over.Status, over.Body)
	}
	if eur := refund("r3", 100, money.EUR); eur.Status != http.StatusUnprocessableEntity || errorCode(t, eur) != "currency_mismatch" {
		t.Fatalf("currency: %d %s", eur.Status, eur.Body)
	}
	rest := refund("r4", 0, money.USD)
	if r := decode[app.RefundJSON](t, rest); r.Amount != usd(600) || r.Status != domain.RefundStatusCompleted {
		t.Fatalf("rest: %s", rest.Body)
	}
	if done := refund("r5", 0, money.USD); done.Status != http.StatusConflict || errorCode(t, done) != "payment_not_refundable" {
		t.Fatalf("after full: %d %s", done.Status, done.Body)
	}

	got, _, _ := svc.Get(ctx, "m_test", p.ID)
	if got.Status != domain.StatusRefunded || got.Refunded != usd(1000) || len(got.Refunds) != 2 {
		t.Fatalf("payment after refunds: %+v", got)
	}
	if n := countOutbox(t, e.pool, p.ID); n != 3 {
		t.Fatalf("outbox rows %d, want captured + 2 refunded", n)
	}

	missing, err := svc.Refund(ctx, app.RefundRequest{MerchantID: "m_test", IdempotencyKey: "r6", PaymentID: uuid.New()})
	if err != nil || missing.Status != http.StatusNotFound {
		t.Fatalf("missing payment: %d %v", missing.Status, err)
	}
}

func TestConcurrentRefundsOneWins(t *testing.T) {
	e := setup(t, 300*time.Millisecond)
	svc := e.service(e.banks, 5*time.Second)
	paid, err := svc.Charge(t.Context(), charge("pay", 1000, "tok_ok"))
	if err != nil {
		t.Fatal(err)
	}
	p := decode[app.PaymentJSON](t, paid)

	var wg sync.WaitGroup
	results := make([]app.Response, 2)
	for i := range results {
		wg.Go(func() {
			a := usd(600)
			resp, err := svc.Refund(t.Context(), app.RefundRequest{
				MerchantID: "m_test", IdempotencyKey: fmt.Sprint("refund-", i), PaymentID: p.ID, Amount: &a,
			})
			if err != nil {
				t.Error(err)
			}
			results[i] = resp
		})
	}
	wg.Wait()

	created, rejected := 0, 0
	for _, r := range results {
		switch {
		case r.Status == http.StatusCreated:
			created++
		case r.Status == http.StatusConflict && errorCode(t, r) == "refund_in_progress",
			r.Status == http.StatusUnprocessableEntity && errorCode(t, r) == "refund_exceeds_captured":
			rejected++
		}
	}
	got, _, _ := svc.Get(t.Context(), "m_test", p.ID)
	if created != 1 || rejected != 1 || got.Refunded != usd(600) {
		t.Fatalf("created %d, rejected %d, refunded %v", created, rejected, got.Refunded)
	}
}

// A refund refused because the payment is still processing is not stored under its key: once the
// inquiry learns the outcome, the merchant's retry with the same key goes through.
func TestRefundOfProcessingPaymentIsRetryableWithSameKey(t *testing.T) {
	e := setup(t, 0)
	svc := e.service(e.banks, 5*time.Second)
	ctx := t.Context()
	slow, err := svc.Charge(ctx, charge("slow", 1000, "tok_slow"))
	if err != nil {
		t.Fatal(err)
	}
	p := decode[app.PaymentJSON](t, slow)
	if p.Status != domain.StatusProcessing {
		t.Fatalf("want processing, got %s", slow.Body)
	}

	refund := app.RefundRequest{MerchantID: "m_test", IdempotencyKey: "refund-early", PaymentID: p.ID}
	early, err := svc.Refund(ctx, refund)
	if err != nil {
		t.Fatal(err)
	}
	if early.Status != http.StatusConflict || errorCode(t, early) != "payment_not_refundable" {
		t.Fatalf("refund of a processing payment: %d %s", early.Status, early.Body)
	}

	startRecovery(t, svc, 5*time.Second)
	waitForPayment(t, svc, p.ID, domain.StatusCaptured)

	later, err := svc.Refund(ctx, refund)
	if err != nil {
		t.Fatal(err)
	}
	if r := decode[app.RefundJSON](t, later); later.Status != http.StatusCreated || r.Status != domain.RefundStatusCompleted {
		t.Fatalf("same key after capture: %d %s", later.Status, later.Body)
	}
}

func TestOpenDisputeRefusesRefundsAndALossShrinksTheRest(t *testing.T) {
	e := setup(t, 0)
	svc := e.service(e.banks, 5*time.Second)
	ctx := t.Context()
	paid, err := svc.Charge(ctx, charge("pay", 1000, "tok_ok"))
	if err != nil {
		t.Fatal(err)
	}
	p := decode[app.PaymentJSON](t, paid)
	dispute := uuid.New()
	record := func(outcome domain.DisputeStatus) {
		t.Helper()
		if recErr := svc.RecordDispute(ctx, p.ID, domain.RecordDispute{DisputeID: dispute, Amount: usd(700), Outcome: outcome}); recErr != nil {
			t.Fatal(recErr)
		}
	}
	record(domain.DisputeOpen)
	record(domain.DisputeOpen) // redelivery

	req := app.RefundRequest{MerchantID: "m_test", IdempotencyKey: "during", PaymentID: p.ID}
	resp, err := svc.Refund(ctx, req)
	if err != nil || resp.Status != http.StatusConflict || errorCode(t, resp) != "payment_disputed" {
		t.Fatalf("refund during dispute: %v %d %s", err, resp.Status, resp.Body)
	}
	record(domain.DisputeLost)
	// Same key again: the refusal was not stored, and now only 300 is left.
	resp, err = svc.Refund(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if r := decode[app.RefundJSON](t, resp); r.Amount != usd(300) {
		t.Fatalf("refund after a lost dispute: %d %s", resp.Status, resp.Body)
	}
	view, _, err := svc.Get(ctx, "m_test", p.ID)
	if err != nil || len(view.Disputes) != 1 || view.Disputes[0].Status != domain.DisputeLost {
		t.Fatalf("view disputes: %+v %v", view.Disputes, err)
	}
	if err := svc.RecordDispute(ctx, uuid.New(), domain.RecordDispute{DisputeID: uuid.New(), Amount: usd(1), Outcome: domain.DisputeOpen}); !errors.Is(err, app.ErrUnknownPayment) {
		t.Fatalf("unknown payment: %v", err)
	}
}
