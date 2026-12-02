//go:build integration

package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/disputes/app"
	"github.com/Gandalff2k/PayFlow/internal/disputes/clients"
	"github.com/Gandalff2k/PayFlow/internal/disputes/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/scheduler"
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

// fakes ---------------------------------------------------------------------------------------

type fakeBank struct {
	mu        sync.Mutex
	epoch     string
	notices   []clients.Notice
	responses map[string][]string
	fail      error
	// block, when set, holds Respond until it is closed.
	block chan struct{}
	held  chan struct{}
	// whileFetching, when set, runs once inside Notices, after the page is cut: another replica
	// acting between this replica's fetch and its transaction.
	whileFetching func()
}

func newFakeBank() *fakeBank { return &fakeBank{epoch: "e1", responses: map[string][]string{}} }

func (b *fakeBank) add(n clients.Notice) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n.Seq = len(b.notices) + 1
	b.notices = append(b.notices, n)
}

func (b *fakeBank) open(caseID string, payment uuid.UUID, amount int64, reason string, respondBy time.Time) {
	a := money.New(amount, money.USD)
	b.add(clients.Notice{Type: "opened", CaseID: caseID, Reference: payment.String(), Amount: &a, Reason: reason, RespondBy: &respondBy})
}

func (b *fakeBank) Notices(_ context.Context, _ string, after, limit int) (clients.Feed, error) {
	b.mu.Lock()
	f := clients.Feed{Epoch: b.epoch}
	if after < len(b.notices) {
		f.Notices = append(f.Notices, b.notices[after:min(len(b.notices), after+limit)]...)
	}
	hook := b.whileFetching
	b.whileFetching = nil
	b.mu.Unlock()
	if hook != nil {
		hook()
	}
	return f, nil
}

// restart is bank-sim losing its in-memory feed: a new epoch whose seqs start at 1 again.
func (b *fakeBank) restart(epoch string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.epoch, b.notices = epoch, nil
}

func (b *fakeBank) Respond(_ context.Context, _, caseID, action string, _ any) error {
	b.mu.Lock()
	block, held := b.block, b.held
	b.block = nil
	b.mu.Unlock()
	if block != nil {
		close(held)
		<-block
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.fail != nil {
		return b.fail
	}
	b.responses[caseID] = append(b.responses[caseID], action)
	return nil
}

type fakeLedger struct {
	mu       sync.Mutex
	failures int
	calls    map[string]int // "freeze:<id>" → calls that reached the ledger
	settled  map[uuid.UUID]string
	frozen   map[uuid.UUID]bool
}

func newFakeLedger() *fakeLedger {
	return &fakeLedger{calls: map[string]int{}, settled: map[uuid.UUID]string{}, frozen: map[uuid.UUID]bool{}}
}

var errLedgerDown = errors.New("ledger down")

func (l *fakeLedger) step(kind string, id uuid.UUID) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.failures > 0 {
		l.failures--
		return errLedgerDown
	}
	l.calls[kind+":"+id.String()]++
	switch kind {
	case "freeze":
		l.frozen[id] = true
	default:
		if !l.frozen[id] {
			return errors.New("not frozen")
		}
		if prev, ok := l.settled[id]; ok && prev != kind {
			return errors.New("already settled")
		}
		l.settled[id] = kind
	}
	return nil
}

func (l *fakeLedger) Freeze(_ context.Context, id, _ uuid.UUID, _ string, _ money.Amount) error {
	return l.step("freeze", id)
}
func (l *fakeLedger) Release(_ context.Context, id uuid.UUID) error { return l.step("release", id) }
func (l *fakeLedger) Debit(_ context.Context, id uuid.UUID, _, _ string, _ money.Amount) error {
	return l.step("debit", id)
}

func (l *fakeLedger) count(kind string, id uuid.UUID) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.calls[kind+":"+id.String()]
}

type fakePayments struct {
	sub   *uuid.UUID
	known map[uuid.UUID]bool
}

func (p fakePayments) Get(_ context.Context, id uuid.UUID) (clients.Payment, error) {
	if !p.known[id] {
		return clients.Payment{}, clients.ErrNotFound
	}
	return clients.Payment{MerchantID: "m_1", SubscriptionID: p.sub, Snapshot: json.RawMessage(`{"id":"` + id.String() + `"}`)}, nil
}

type fakeBilling struct{}

func (fakeBilling) Subscription(context.Context, string, uuid.UUID) (json.RawMessage, error) {
	return json.RawMessage(`{"status":"active"}`), nil
}

// harness -------------------------------------------------------------------------------------

type env struct {
	t        *testing.T
	pool     *pgxpool.Pool
	bank     *fakeBank
	ledger   *fakeLedger
	payments fakePayments
}

func newEnv(t *testing.T) *env {
	_, pool := pg.NewDatabase(t, migrations.Disputes())
	return &env{t: t, pool: pool, bank: newFakeBank(), ledger: newFakeLedger(), payments: fakePayments{known: map[uuid.UUID]bool{}}}
}

func (e *env) service() *app.Service {
	fees, _ := app.ParseFees(app.DefaultFees)
	return app.NewService(e.pool, app.Config{
		Banks: []string{"bank_a"}, Fees: fees, PollInterval: 20 * time.Millisecond,
		StepLease: 5 * time.Second, StepBatch: 20, BaseBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
	}, e.payments, fakeBilling{}, e.ledger, e.bank, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
}

func (e *env) payment() uuid.UUID {
	id := uuid.New()
	e.payments.known[id] = true
	return id
}

// settle polls the feed and runs steps until nothing is left to do.
func (e *env) settle(svc *app.Service) {
	e.t.Helper()
	for range 50 {
		if _, err := svc.PollOnce(e.t.Context(), "bank_a"); err != nil {
			e.t.Fatal(err)
		}
		n, err := svc.StepRound(e.t.Context())
		if err != nil {
			e.t.Fatal(err)
		}
		if n == 0 && e.pendingSteps() == 0 {
			return
		}
		time.Sleep(15 * time.Millisecond) // let a retry's backoff pass
	}
	e.t.Fatalf("saga did not settle: %d steps pending", e.pendingSteps())
}

func (e *env) pendingSteps() int {
	return e.count(`SELECT count(*) FROM saga_steps WHERE status = 'pending'`)
}

func (e *env) dispute(caseID string) app.DisputeJSON {
	e.t.Helper()
	var id uuid.UUID
	if err := e.pool.QueryRow(e.t.Context(), `SELECT id FROM disputes WHERE case_id = $1`, caseID).Scan(&id); err != nil {
		e.t.Fatalf("dispute %s: %v", caseID, err)
	}
	d, _, err := e.service().Get(e.t.Context(), "", id)
	if err != nil {
		e.t.Fatal(err)
	}
	return d
}

func (e *env) events(paymentID uuid.UUID) []string {
	rows, err := e.pool.Query(e.t.Context(), `SELECT headers->>'type' FROM outbox WHERE key = $1 ORDER BY id`, paymentID.String())
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		_ = rows.Scan(&s)
		out = append(out, s)
	}
	return out
}

func (e *env) runDeadlines(svc *app.Service) {
	ctx, cancel := context.WithCancel(e.t.Context())
	w := scheduler.NewWorker(e.pool, scheduler.Config{PollInterval: 10 * time.Millisecond, BatchSize: 10, MaxAttempts: 3, BaseBackoff: 10 * time.Millisecond},
		map[string]scheduler.Handler{app.TaskDeadline: svc.Deadline}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	done := make(chan struct{})
	go func() { _ = w.Run(ctx); close(done) }()
	e.t.Cleanup(func() { cancel(); <-done })
}

// tests ---------------------------------------------------------------------------------------

func TestContestedAndWon(t *testing.T) {
	e := newEnv(t)
	svc := e.service()
	pay := e.payment()
	e.bank.open("cb_1", pay, 1000, "product_not_received", time.Now().Add(time.Hour))
	e.settle(svc)

	d := e.dispute("cb_1")
	if d.Status != domain.StatusNeedsResponse || d.Funds != domain.FundsFrozen || d.MerchantID != "m_1" || len(d.Evidence) == 0 {
		t.Fatalf("after opening: %+v", d)
	}
	if _, err := svc.Respond(t.Context(), "m_2", d.ID, domain.ActionContest, &domain.Evidence{Text: "x"}); !errors.Is(err, app.ErrNotFound) {
		t.Fatalf("other merchant: %v", err)
	}
	if _, err := svc.Respond(t.Context(), "m_1", d.ID, domain.ActionContest, &domain.Evidence{Text: "delivered, tracking 123"}); err != nil {
		t.Fatal(err)
	}
	e.settle(svc)
	if reviewed := e.dispute("cb_1"); reviewed.Status != domain.StatusUnderReview || !slices.Equal(e.bank.responses["cb_1"], []string{"contest"}) {
		t.Fatalf("after contest: %s %v", reviewed.Status, e.bank.responses)
	}
	var deadlines int
	_ = e.pool.QueryRow(t.Context(), `SELECT count(*) FROM scheduled_tasks`).Scan(&deadlines)
	if deadlines != 0 {
		t.Fatalf("deadline task left after the response: %d", deadlines)
	}

	e.bank.add(clients.Notice{Type: "resolved", CaseID: "cb_1", Outcome: "won"})
	e.settle(svc)
	d = e.dispute("cb_1")
	if d.Status != domain.StatusWon || d.Funds != domain.FundsReleased || e.ledger.count("release", d.ID) != 1 || e.ledger.count("debit", d.ID) != 0 {
		t.Fatalf("after won: %+v", d)
	}
	if got := e.events(pay); !slices.Equal(got, []string{contracts.TypeDisputeOpened, contracts.TypeDisputeWon}) {
		t.Fatalf("events %v", got)
	}
}

func TestUnansweredIsLostAtTheDeadline(t *testing.T) {
	e := newEnv(t)
	sub := uuid.New()
	e.payments.sub = &sub
	svc := e.service()
	e.runDeadlines(svc)
	pay := e.payment()
	e.bank.open("cb_1", pay, 1000, "fraudulent", time.Now().Add(300*time.Millisecond))
	e.settle(svc)
	if d := e.dispute("cb_1"); d.Status != domain.StatusNeedsResponse {
		t.Fatalf("before the deadline: %s", d.Status)
	}
	deadline := time.Now().Add(10 * time.Second)
	for e.dispute("cb_1").Status != domain.StatusLost {
		if time.Now().After(deadline) {
			t.Fatal("deadline never fired")
		}
		time.Sleep(20 * time.Millisecond)
	}
	e.settle(svc)
	d := e.dispute("cb_1")
	if d.Resolution != contracts.ResolutionDeadline || d.Funds != domain.FundsDebited || !slices.Equal(e.bank.responses["cb_1"], []string{"accept"}) {
		t.Fatalf("after the deadline: %+v %v", d, e.bank.responses)
	}
	if _, err := svc.Respond(t.Context(), "m_1", d.ID, domain.ActionContest, &domain.Evidence{Text: "late"}); !errors.Is(err, domain.ErrNotOpen) {
		t.Fatalf("respond after the deadline: %v", err)
	}
	var lost contracts.DisputeLost
	if err := e.pool.QueryRow(t.Context(), `SELECT payload->'data' FROM outbox WHERE headers->>'type' = $1`, contracts.TypeDisputeLost).Scan(&lost); err != nil {
		t.Fatal(err)
	}
	if !lost.Fraud || lost.Fee.Minor != 1500 || lost.SubscriptionID == nil || *lost.SubscriptionID != sub {
		t.Fatalf("lost event %+v", lost)
	}
}

func TestWithdrawnWhileFreezingIsReleased(t *testing.T) {
	e := newEnv(t)
	svc := e.service()
	pay := e.payment()
	e.ledger.failures = 2 // freeze fails twice, then works
	e.bank.open("cb_1", pay, 1000, "general", time.Now().Add(time.Hour))
	if _, err := svc.PollOnce(t.Context(), "bank_a"); err != nil {
		t.Fatal(err)
	}
	_, _ = svc.StepRound(t.Context()) // collect
	_, _ = svc.StepRound(t.Context()) // freeze fails
	e.bank.add(clients.Notice{Type: "withdrawn", CaseID: "cb_1"})
	e.settle(svc)
	d := e.dispute("cb_1")
	if d.Status != domain.StatusWithdrawn || d.Funds != domain.FundsReleased || e.ledger.count("freeze", d.ID) != 1 || e.ledger.count("release", d.ID) != 1 {
		t.Fatalf("withdrawn: %+v, calls %v", d, e.ledger.calls)
	}
	if got := e.events(pay); !slices.Equal(got, []string{contracts.TypeDisputeOpened, contracts.TypeDisputeWon}) {
		t.Fatalf("events %v", got)
	}
	var freezeAttempts int
	_ = e.pool.QueryRow(t.Context(), `SELECT attempts FROM saga_steps WHERE step = 'freeze'`).Scan(&freezeAttempts)
	if freezeAttempts != 3 {
		t.Fatalf("freeze attempts %d, want 3", freezeAttempts)
	}
}

func TestUnknownPaymentIsUnmatched(t *testing.T) {
	e := newEnv(t)
	svc := e.service()
	e.bank.open("cb_1", uuid.New(), 1000, "general", time.Now().Add(time.Hour))
	e.settle(svc)
	d := e.dispute("cb_1")
	if d.Status != domain.StatusUnmatched || d.Funds != domain.FundsNone || len(e.ledger.calls) != 0 {
		t.Fatalf("unmatched: %+v", d)
	}
	var outbox int
	_ = e.pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox`).Scan(&outbox)
	if outbox != 0 {
		t.Fatalf("%d events for an unmatched dispute", outbox)
	}
}

func TestTwoReplicasApplyEachNoticeAndStepOnce(t *testing.T) {
	e := newEnv(t)
	const n = 30
	for i := range n {
		e.bank.open(fmt.Sprint("cb_", i), e.payment(), 1000, "general", time.Now().Add(time.Hour))
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for range 2 {
		svc := e.service()
		wg.Go(func() { _ = svc.PollFeeds(ctx) })
		wg.Go(func() { _ = svc.RunSteps(ctx) })
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		var waiting int
		_ = e.pool.QueryRow(t.Context(), `SELECT count(*) FROM disputes WHERE status = 'needs_response'`).Scan(&waiting)
		if waiting == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d disputes reached needs_response", waiting, n)
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := range n {
		e.bank.add(clients.Notice{Type: "resolved", CaseID: fmt.Sprint("cb_", i), Outcome: []string{"won", "lost"}[i%2]})
	}
	for settledFunds(e) < n {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d disputes settled", settledFunds(e), n)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	var disputes, notices, opened int
	_ = e.pool.QueryRow(t.Context(), `SELECT count(*) FROM disputes`).Scan(&disputes)
	_ = e.pool.QueryRow(t.Context(), `SELECT count(*) FROM bank_notices`).Scan(&notices)
	_ = e.pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox WHERE headers->>'type' = 'dispute.opened'`).Scan(&opened)
	if disputes != n || notices != 2*n || opened != n {
		t.Fatalf("disputes %d, notices %d, opened events %d; want %d, %d, %d", disputes, notices, opened, n, 2*n, n)
	}
	e.ledger.mu.Lock()
	defer e.ledger.mu.Unlock()
	for key, calls := range e.ledger.calls {
		if calls != 1 {
			t.Fatalf("%s called %d times", key, calls)
		}
	}
	if len(e.ledger.calls) != 2*n {
		t.Fatalf("ledger calls %d, want %d", len(e.ledger.calls), 2*n)
	}
}

func countStatus(e *env, status string) int {
	return e.count(`SELECT count(*) FROM disputes WHERE status = $1`, status)
}

func settledFunds(e *env) int {
	return e.count(`SELECT count(*) FROM disputes WHERE funds IN ('released', 'debited')`)
}

func (e *env) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(e.t.Context(), sql, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

// A worker whose lease ran out while its call was in flight must not record the result: the step
// was claimed again, and the new owner records it (P15).
func TestStaleStepResultIsDropped(t *testing.T) {
	e := newEnv(t)
	svc := e.service()
	e.bank.open("cb_1", e.payment(), 1000, "general", time.Now().Add(time.Hour))
	e.settle(svc)
	d := e.dispute("cb_1")
	if _, err := svc.Respond(t.Context(), "m_1", d.ID, domain.ActionContest, &domain.Evidence{Text: "x"}); err != nil {
		t.Fatal(err)
	}
	e.bank.block, e.bank.held = make(chan struct{}), make(chan struct{})
	release, held := e.bank.block, e.bank.held
	done := make(chan error)
	go func() { _, err := svc.StepRound(context.Background()); done <- err }()
	<-held
	// Another replica claims the step after the lease: attempts moves on.
	if _, err := e.pool.Exec(t.Context(), `UPDATE saga_steps SET attempts = attempts + 1 WHERE step = 'submit'`); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var status string
	_ = e.pool.QueryRow(t.Context(), `SELECT status FROM saga_steps WHERE step = 'submit'`).Scan(&status)
	if d := e.dispute("cb_1"); status != "pending" || d.Status != domain.StatusSubmitting {
		t.Fatalf("stale result recorded: step %s, dispute %s", status, d.Status)
	}
	// The new owner (here: the next claim once the lease passes) records it.
	if _, err := e.pool.Exec(t.Context(), `UPDATE saga_steps SET lease_until = now() WHERE step = 'submit'`); err != nil {
		t.Fatal(err)
	}
	e.settle(svc)
	if d := e.dispute("cb_1"); d.Status != domain.StatusUnderReview {
		t.Fatalf("status %s", d.Status)
	}
}

func TestDeadlineRacesTheMerchant(t *testing.T) {
	e := newEnv(t)
	svc := e.service()
	const n = 15
	for i := range n {
		e.bank.open(fmt.Sprint("cb_", i), e.payment(), 1000, "general", time.Now().Add(400*time.Millisecond))
	}
	e.settle(svc)
	e.runDeadlines(svc)
	time.Sleep(350 * time.Millisecond)
	var wg sync.WaitGroup
	for i := range n {
		id := e.dispute(fmt.Sprint("cb_", i)).ID
		wg.Go(func() {
			_, _ = svc.Respond(context.Background(), "m_1", id, domain.ActionContest, &domain.Evidence{Text: "x"})
		})
	}
	wg.Wait()
	deadline := time.Now().Add(10 * time.Second)
	for countStatus(e, "needs_response") > 0 {
		if time.Now().After(deadline) {
			t.Fatal("deadline never fired")
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := range n {
		d := e.dispute(fmt.Sprint("cb_", i))
		won := d.Response.By == "merchant" && d.Status == domain.StatusSubmitting
		lost := d.Response.By == "deadline" && d.Status == domain.StatusLost
		if won == lost {
			t.Fatalf("dispute %d: status %s, response %+v", i, d.Status, d.Response)
		}
	}
	var outcomes int
	_ = e.pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox WHERE headers->>'type' = 'dispute.lost'`).Scan(&outcomes)
	if outcomes != countStatus(e, "lost") {
		t.Fatalf("lost events %d for %d lost disputes", outcomes, countStatus(e, "lost"))
	}
}

func TestFeedPageReadBeforeAnotherReplicaResetTheCursorIsDiscarded(t *testing.T) {
	e := newEnv(t)
	a, b := e.service(), e.service()
	for i := range 3 {
		e.bank.open(fmt.Sprint("cb_old_", i), e.payment(), 1000, "general", time.Now().Add(time.Hour))
	}
	e.settle(a)

	e.bank.restart("e2")
	for i := range 5 {
		e.bank.open(fmt.Sprint("cb_new_", i), e.payment(), 1000, "general", time.Now().Add(time.Hour))
	}
	// A fetches after=3 (its cursor is still the old epoch's) and gets seqs 4 and 5 of the new
	// feed. Before A's transaction, B sees the new epoch and resets the cursor to 0.
	e.bank.whileFetching = func() {
		if _, err := b.PollOnce(t.Context(), "bank_a"); err != nil {
			t.Error(err)
		}
	}
	more, err := a.PollOnce(t.Context(), "bank_a")
	if err != nil {
		t.Fatal(err)
	}
	if !more {
		t.Fatal("a page that does not start at the cursor must ask for another read")
	}
	e.settle(a)
	for i := range 5 {
		if d := e.dispute(fmt.Sprint("cb_new_", i)); d.Status != domain.StatusNeedsResponse {
			t.Fatalf("cb_new_%d: %s", i, d.Status)
		}
	}
	if n := e.count(`SELECT count(*) FROM disputes`); n != 8 {
		t.Fatalf("%d disputes, want 8", n)
	}
}
