//go:build integration

package app_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/testinfra"
	"github.com/Gandalff2k/PayFlow/internal/settlement/app"
	"github.com/Gandalff2k/PayFlow/internal/settlement/clients"
	"github.com/Gandalff2k/PayFlow/internal/settlement/file"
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

type line struct {
	typ, ref, item string
	gross, fee     int64
}

func capture(ref string, gross int64) line {
	return line{file.TypeCapture, ref, ref, gross, gross / 100}
}

type fakeBank struct {
	mu     sync.Mutex
	files  map[string][]line
	broken map[string]bool
	// flaky counts downloads of a file that drop the connection before its totals.
	flaky    map[string]int
	large    map[string]int
	payouts  map[uuid.UUID]int
	failing  map[string]bool
	requests int
}

func key(bank string, p int64) string { return bank + "/" + strconv.FormatInt(p, 10) }

func (b *fakeBank) File(_ context.Context, bank string, p int64) (io.ReadCloser, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.requests++
	head := fmt.Sprintf("file-%s-%d,%s,%d,2026-12-01T10:00:00Z,2026-12-01T11:00:00Z\n%s\n", bank, p, bank, p,
		"type,reference,item_ref,currency,gross_minor,fee_minor,net_minor,booked_at")
	if n, ok := b.large[key(bank, p)]; ok {
		pr, pw := io.Pipe()
		go func() {
			_, _ = io.WriteString(pw, head)
			var sum int64
			for i := range n {
				id := uuid.New()
				g := int64(100 + i%1000)
				sum += g
				_, _ = fmt.Fprintf(pw, "capture,%s,%s,USD,%d,0,%d,2026-12-01T10:00:00Z\n", id, id, g, g)
			}
			_, _ = fmt.Fprintf(pw, "total,,,USD,%d,0,%d,\n", sum, sum)
			_ = pw.Close()
		}()
		return pr, nil
	}
	lines, ok := b.files[key(bank, p)]
	if !ok {
		return nil, clients.ErrNotReady
	}
	var sb strings.Builder
	sb.WriteString(head)
	var gross, fee int64
	for _, l := range lines {
		fmt.Fprintf(&sb, "%s,%s,%s,USD,%d,%d,%d,2026-12-01T10:30:00Z\n", l.typ, l.ref, l.item, l.gross, l.fee, l.gross-l.fee)
		gross, fee = gross+l.gross, fee+l.fee
	}
	if b.broken[key(bank, p)] {
		gross++
	}
	if len(lines) > 0 {
		fmt.Fprintf(&sb, "total,,,USD,%d,%d,%d,\n", gross, fee, gross-fee)
	}
	body := sb.String()
	if b.flaky[key(bank, p)] > 0 {
		b.flaky[key(bank, p)]--
		cut := strings.Index(body, "total,")
		return io.NopCloser(io.MultiReader(strings.NewReader(body[:cut]), iotest.ErrReader(syscall.ECONNRESET))), nil
	}
	return io.NopCloser(strings.NewReader(body)), nil
}

func (b *fakeBank) Payout(_ context.Context, id uuid.UUID, merchant string, _ money.Amount) (clients.PayoutResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.payouts[id]++
	if b.failing[merchant] {
		return clients.PayoutResult{Status: "failed", Code: "account_closed"}, nil
	}
	return clients.PayoutResult{Status: "paid", RailRef: "po_" + id.String()}, nil
}

type fakeLedger struct {
	mu        sync.Mutex
	items     map[string][]clients.ReceivableItem
	settled   map[string]int
	released  map[uuid.UUID]int
	available map[string]int64
	reserved  map[uuid.UUID]int64
	ended     map[uuid.UUID]string
}

func (l *fakeLedger) book(bank, kind, ref string, amount int64) {
	l.bookIn(bank, kind, ref, "USD", amount)
}

func (l *fakeLedger) bookIn(bank, kind, ref, currency string, amount int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var pay *uuid.UUID
	if id, err := uuid.Parse(ref); err == nil && kind == "payment_captured" {
		pay = &id
	}
	items := l.items[bank]
	l.items[bank] = append(items, clients.ReceivableItem{
		Seq: int64(len(items) + 1), Kind: kind, ExternalRef: ref, PaymentID: pay, Currency: currency, AmountMinor: amount, CreatedAt: time.Now(),
	})
}

func (l *fakeLedger) ReceivableItems(_ context.Context, bank, after string, limit int) (clients.FeedPage, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	from, _ := strconv.Atoi(after)
	items := l.items[bank]
	to := min(len(items), from+limit)
	return clients.FeedPage{Items: slices.Clone(items[from:to]), Next: strconv.Itoa(to)}, nil
}

func (l *fakeLedger) Settle(_ context.Context, fileID, _ string, _ []file.Total) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.settled[fileID]++
	return nil
}

func (l *fakeLedger) Release(_ context.Context, _ string, ids []uuid.UUID) (clients.Released, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, id := range ids {
		l.released[id]++
	}
	return clients.Released{}, nil
}

func (l *fakeLedger) Payable(context.Context) ([]clients.Payable, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []clients.Payable
	for m, a := range l.available {
		if a > 0 {
			out = append(out, clients.Payable{MerchantID: m, Currency: "USD", AvailableMinor: a})
		}
	}
	return out, nil
}

func (l *fakeLedger) Reserve(_ context.Context, id uuid.UUID, merchant string, cur money.Currency) (money.Amount, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if a, ok := l.reserved[id]; ok {
		return money.New(a, cur), nil
	}
	a := l.available[merchant]
	if a <= 0 {
		return money.Amount{}, clients.ErrNothingToPay
	}
	l.reserved[id], l.available[merchant] = a, 0
	return money.New(a, cur), nil
}

func (l *fakeLedger) end(id uuid.UUID, how string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if prev, ok := l.ended[id]; ok && prev != how {
		return fmt.Errorf("payout %s already %s", id, prev)
	}
	l.ended[id] = how
	return nil
}

func (l *fakeLedger) Complete(_ context.Context, id uuid.UUID) error { return l.end(id, "complete") }
func (l *fakeLedger) Cancel(_ context.Context, id uuid.UUID) error   { return l.end(id, "cancel") }

type env struct {
	t      *testing.T
	pool   *pgxpool.Pool
	bank   *fakeBank
	ledger *fakeLedger
	svcs   []*app.Service
}

func newEnv(t *testing.T, replicas int) *env { return newEnvOn(t, pg, replicas) }

func newEnvOn(t *testing.T, pg *testinfra.Postgres, replicas int) *env {
	_, pool := pg.NewDatabase(t, migrations.Settlement())
	e := &env{
		t: t, pool: pool,
		bank: &fakeBank{files: map[string][]line{}, broken: map[string]bool{}, flaky: map[string]int{}, large: map[string]int{}, payouts: map[uuid.UUID]int{}, failing: map[string]bool{}},
		ledger: &fakeLedger{
			items: map[string][]clients.ReceivableItem{}, settled: map[string]int{}, released: map[uuid.UUID]int{},
			available: map[string]int64{}, reserved: map[uuid.UUID]int64{}, ended: map[uuid.UUID]string{},
		},
	}
	for range replicas {
		e.svcs = append(e.svcs, app.NewService(pool, app.Config{
			Banks: []string{"bank_a"}, Period: time.Hour, FileDelay: time.Minute, GracePeriods: 2, PayoutInterval: time.Hour,
			PollInterval: 10 * time.Millisecond, StepLease: 30 * time.Second, FetchLease: time.Minute, StepBatch: 20,
			BaseBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond, CallTimeout: 5 * time.Second, FileTimeout: time.Minute,
		}, e.bank, e.ledger, slog.New(slog.DiscardHandler), prometheus.NewRegistry()))
	}
	return e
}

// drain runs step rounds on every replica at once until no step is pending.
func (e *env) drain() {
	e.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var wg sync.WaitGroup
		for _, s := range e.svcs {
			wg.Go(func() {
				if _, err := s.StepRound(e.t.Context()); err != nil {
					e.t.Error(err)
				}
			})
		}
		wg.Wait()
		if e.count(`SELECT count(*) FROM steps WHERE status = 'pending'`) == 0 {
			return
		}
		if time.Now().After(deadline) {
			var errs []string
			rows, _ := e.pool.Query(e.t.Context(), `SELECT kind || ' ' || key || ': ' || last_error FROM steps WHERE status = 'pending'`)
			for rows.Next() {
				var s string
				_ = rows.Scan(&s)
				errs = append(errs, s)
			}
			rows.Close()
			e.t.Fatalf("steps still pending: %v", errs)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (e *env) process(bank string, p int64) {
	e.t.Helper()
	if err := e.svcs[0].RequestFile(e.t.Context(), bank, p); err != nil {
		e.t.Fatal(err)
	}
	e.drain()
}

func (e *env) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(e.t.Context(), sql, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) discrepancies() map[string]string {
	e.t.Helper()
	rows, err := e.pool.Query(e.t.Context(), `SELECT item_ref, kind || '/' || status FROM discrepancies`)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var ref, v string
		_ = rows.Scan(&ref, &v)
		if prev, ok := out[ref]; ok {
			v = prev + "," + v
		}
		out[ref] = v
	}
	return out
}

func TestEveryFaultYieldsExactlyItsDiscrepancy(t *testing.T) {
	e := newEnv(t, 1)
	clean, drop, amount, dup := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	unknown := uuid.NewString()
	refundID, caseID := uuid.NewString(), "cb_1"
	for _, ref := range []string{clean, drop, amount, dup} {
		e.ledger.book("bank_a", "payment_captured", ref, 1000)
	}
	e.ledger.book("bank_a", "payment_refunded", refundID, -300)
	e.ledger.book("bank_a", "dispute_debit", caseID, -500)
	e.bank.files[key("bank_a", 10)] = []line{
		capture(clean, 1000), capture(amount, 999), capture(dup, 1000), capture(dup, 1000), capture(unknown, 777),
		{file.TypeRefund, clean, refundID, -300, 0}, {file.TypeChargeback, clean, caseID, -500, 0},
	}
	e.bank.files[key("bank_a", 11)] = nil
	e.bank.files[key("bank_a", 12)] = nil

	e.process("bank_a", 10)
	got := e.discrepancies()
	if len(got) != 2 || got[dup] != "duplicate_in_bank/open" || got[amount] != "amount_mismatch/open" {
		t.Fatalf("after file 10: %v", got)
	}
	if e.ledger.settled["file-bank_a-10"] != 1 {
		t.Fatalf("file booked %d times", e.ledger.settled["file-bank_a-10"])
	}
	if e.ledger.released[uuid.MustParse(clean)] != 1 || e.ledger.released[uuid.MustParse(dup)] != 1 || len(e.ledger.released) != 2 {
		t.Fatalf("released %v: only matched captures, not the mismatched one", e.ledger.released)
	}

	e.process("bank_a", 11)
	if got = e.discrepancies(); len(got) != 3 || got[unknown] != "missing_in_ledger/open" {
		t.Fatalf("after file 11: %v", got)
	}
	e.process("bank_a", 12)
	if got = e.discrepancies(); len(got) != 4 || got[drop] != "missing_in_bank/open" {
		t.Fatalf("after file 12: %v", got)
	}
	if n := e.count(`SELECT count(*) FROM outbox WHERE headers->>'type' = 'settlement.discrepancy_found'`); n != 4 {
		t.Fatalf("%d discrepancy events, want 4", n)
	}
	if n := e.count(`SELECT count(*) FROM outbox WHERE key = 'file-bank_a-10'`); n != 3 {
		t.Fatalf("%d events keyed by file 10, want 3 (missing_in_bank belongs to file 12)", n)
	}

	// The same file processed again changes nothing.
	if _, err := e.pool.Exec(t.Context(), `UPDATE steps SET status = 'pending', lease_until = now() WHERE key = 'bank_a/10'`); err != nil {
		t.Fatal(err)
	}
	e.drain()
	if n := e.count(`SELECT count(*) FROM discrepancies`); n != 4 || e.count(`SELECT count(*) FROM file_lines`) != 7 {
		t.Fatalf("a repeat changed something: %d discrepancies", n)
	}
}

func TestLateArrivalsMatchWithinGraceAndAutoResolve(t *testing.T) {
	e := newEnv(t, 1)
	lateLine, lateBook := uuid.NewString(), uuid.NewString()
	e.ledger.book("bank_a", "payment_captured", lateLine, 1000)
	e.bank.files[key("bank_a", 20)] = []line{capture(lateBook, 500)}
	e.bank.files[key("bank_a", 21)] = []line{capture(lateLine, 1000)}
	e.bank.files[key("bank_a", 22)] = nil

	e.process("bank_a", 20)
	e.process("bank_a", 21)
	got := e.discrepancies()
	if len(got) != 1 || got[lateBook] != "missing_in_ledger/open" {
		t.Fatalf("after 21: %v (the book item matched its line one file later, within grace)", got)
	}
	e.ledger.book("bank_a", "payment_captured", lateBook, 500)
	e.process("bank_a", 22)
	if got = e.discrepancies(); len(got) != 1 || got[lateBook] != "missing_in_ledger/auto_resolved" {
		t.Fatalf("after 22: %v", got)
	}
	if e.ledger.released[uuid.MustParse(lateBook)] != 1 || e.ledger.released[uuid.MustParse(lateLine)] != 1 {
		t.Fatalf("both late matches released: %v", e.ledger.released)
	}
	if n := e.count(`SELECT count(*) FROM outbox`); n != 1 {
		t.Fatalf("%d events, auto-resolve publishes none", n)
	}
}

func TestTotalsMismatchRejectsTheFile(t *testing.T) {
	e := newEnv(t, 1)
	pay := uuid.NewString()
	e.ledger.book("bank_a", "payment_captured", pay, 1000)
	e.bank.files[key("bank_a", 30)] = []line{capture(pay, 1000)}
	e.bank.broken[key("bank_a", 30)] = true
	e.process("bank_a", 30)
	if n := e.count(`SELECT count(*) FROM files WHERE status = 'rejected' AND reject_reason = 'file_totals_mismatch'`); n != 1 {
		t.Fatalf("rejected files: %d", n)
	}
	if e.count(`SELECT count(*) FROM file_lines`) != 0 || len(e.ledger.settled) != 0 || e.count(`SELECT count(*) FROM book_items`) != 0 {
		t.Fatalf("a rejected file must not be matched or booked")
	}
}

func TestABrokenDownloadIsRetriedNotRejected(t *testing.T) {
	e := newEnv(t, 1)
	pay := uuid.NewString()
	e.ledger.book("bank_a", "payment_captured", pay, 1000)
	e.bank.files[key("bank_a", 31)] = []line{capture(pay, 1000)}
	e.bank.flaky[key("bank_a", 31)] = 2
	e.process("bank_a", 31)
	if e.bank.flaky[key("bank_a", 31)] != 0 {
		t.Fatalf("the file was not downloaded again after the broken downloads")
	}
	if n := e.count(`SELECT count(*) FROM files WHERE status = 'booked'`); n != 1 || e.count(`SELECT count(*) FROM files WHERE status = 'rejected'`) != 0 {
		t.Fatalf("a dropped connection must not reject the file: booked %d", n)
	}
	if e.ledger.settled["file-bank_a-31"] != 1 || e.ledger.released[uuid.MustParse(pay)] != 1 {
		t.Fatalf("settled %v, released %v", e.ledger.settled, e.ledger.released)
	}
}

func TestIngestLeavesNoPgBouncerConnectionBusy(t *testing.T) {
	t.Setenv("TEST_PGBOUNCER", "1")
	behind, err := testinfra.StartPostgres(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(behind.Stop)
	e := newEnvOn(t, behind, 1)
	pay := uuid.NewString()
	e.ledger.book("bank_a", "payment_captured", pay, 1000)
	e.bank.files[key("bank_a", 40)] = []line{capture(pay, 1000)}
	e.bank.files[key("bank_a", 41)] = nil
	e.bank.files[key("bank_a", 42)] = []line{capture(uuid.NewString(), 1000)}
	e.bank.broken[key("bank_a", 42)] = true
	for p := int64(40); p <= 42; p++ {
		e.process("bank_a", p)
	}
	busy := 0
	for range 20 { // a connection just given back may still show as active
		if busy = behind.BusyServers(t, e.pool); busy == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%d server connections still busy with no transaction open", busy)
}

// More rejected files at once than the pool has connections: rejecting one takes a connection, so
// the download's own must be back by then.
func TestManyRejectedFilesAtOnceDoNotStarveThePool(t *testing.T) {
	e := newEnv(t, 1)
	files := int64(e.pool.Config().MaxConns) + 4
	for p := range files {
		e.bank.files[key("bank_a", p)] = []line{capture(uuid.NewString(), 1000)}
		e.bank.broken[key("bank_a", p)] = true
		if err := e.svcs[0].RequestFile(t.Context(), "bank_a", p); err != nil {
			t.Fatal(err)
		}
	}
	e.drain()
	if n := e.count(`SELECT count(*) FROM files WHERE status = 'rejected'`); int64(n) != files {
		t.Fatalf("rejected %d of %d files", n, files)
	}
}

func TestSameAmountInAnotherCurrencyIsAMismatch(t *testing.T) {
	e := newEnv(t, 1)
	pay := uuid.NewString()
	e.ledger.bookIn("bank_a", "payment_captured", pay, "EUR", 1000)
	e.bank.files[key("bank_a", 32)] = []line{capture(pay, 1000)}
	e.process("bank_a", 32)
	if got := e.discrepancies(); len(got) != 1 || got[pay] != "amount_mismatch/open" {
		t.Fatalf("discrepancies %v", got)
	}
	if len(e.ledger.released) != 0 {
		t.Fatalf("a capture in another currency must stay pending: released %v", e.ledger.released)
	}
}

func TestAnOldFileFetchedByHandDoesNotAgeNewBookItems(t *testing.T) {
	e := newEnv(t, 1)
	pay := uuid.NewString()
	for p := int64(50); p <= 53; p++ {
		e.bank.files[key("bank_a", p)] = nil
	}
	e.bank.files[key("bank_a", 30)] = nil
	e.process("bank_a", 50)
	e.process("bank_a", 51)
	e.ledger.book("bank_a", "payment_captured", pay, 1000)
	e.process("bank_a", 30)
	if n := e.count(`SELECT pulled_period FROM book_items WHERE external_ref = $1`, pay); n != 51 {
		t.Fatalf("pulled_period %d, want 51: the newest file of the bank, not the old one", n)
	}
	e.process("bank_a", 52)
	if got := e.discrepancies(); len(got) != 0 {
		t.Fatalf("raised within grace: %v", got)
	}
	e.bank.files[key("bank_a", 53)] = []line{capture(pay, 1000)}
	e.process("bank_a", 53)
	if got := e.discrepancies(); len(got) != 0 || e.ledger.released[uuid.MustParse(pay)] != 1 {
		t.Fatalf("discrepancies %v, released %v", got, e.ledger.released)
	}
}

func TestTwoReplicasIngestBookAndPayOnce(t *testing.T) {
	e := newEnv(t, 3)
	var lines []line
	for range 50 {
		ref := uuid.NewString()
		e.ledger.book("bank_a", "payment_captured", ref, 1000)
		lines = append(lines, capture(ref, 1000))
	}
	for p := int64(40); p < 44; p++ {
		e.bank.files[key("bank_a", p)] = lines
		lines = nil
		if err := e.svcs[int(p)%3].RequestFile(t.Context(), "bank_a", p); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 20 {
		e.ledger.available[fmt.Sprintf("m_%d", i)] = int64(100 * (i + 1))
	}
	e.ledger.available["m_0"] = 0
	e.bank.failing["m_1"] = true
	if _, err := e.svcs[0].RunPayoutsNow(t.Context()); err != nil {
		t.Fatal(err)
	}
	e.drain()

	if n := e.count(`SELECT count(*) FROM files`); n != 4 || e.count(`SELECT count(*) FROM file_lines`) != 50 {
		t.Fatalf("files %d, lines %d", n, e.count(`SELECT count(*) FROM file_lines`))
	}
	for f, n := range e.ledger.settled {
		if n != 1 {
			t.Fatalf("%s booked %d times", f, n)
		}
	}
	if len(e.ledger.released) != 50 || e.count(`SELECT count(*) FROM discrepancies`) != 0 {
		t.Fatalf("released %d, discrepancies %d", len(e.ledger.released), e.count(`SELECT count(*) FROM discrepancies`))
	}
	if len(e.bank.payouts) != 19 {
		t.Fatalf("%d transfers, want 19", len(e.bank.payouts))
	}
	for id, n := range e.bank.payouts {
		if n != 1 {
			t.Fatalf("payout %s transferred %d times", id, n)
		}
	}
	if paid := e.count(`SELECT count(*) FROM payouts WHERE status = 'paid'`); paid != 18 {
		t.Fatalf("paid %d", paid)
	}
	if e.count(`SELECT count(*) FROM payouts WHERE status = 'failed' AND merchant_id = 'm_1' AND failure_code = 'account_closed'`) != 1 {
		t.Fatalf("m_1's payout must fail")
	}
	if e.count(`SELECT count(*) FROM outbox WHERE headers->>'type' = 'payout.completed'`) != 18 ||
		e.count(`SELECT count(*) FROM outbox WHERE headers->>'type' = 'payout.failed' AND key = 'm_1'`) != 1 {
		t.Fatalf("payout events")
	}
	if e.count(`SELECT count(*) FROM payouts WHERE merchant_id = 'm_0'`) != 0 {
		t.Fatalf("a merchant with nothing available gets no payout")
	}
}

func TestLargeFileStreamsIn(t *testing.T) {
	e := newEnv(t, 1)
	e.bank.large[key("bank_load", 1)] = 100_000
	start := time.Now()
	e.process("bank_load", 1)
	took := time.Since(start)
	if n := e.count(`SELECT lines FROM files WHERE bank = 'bank_load'`); n != 100_000 {
		t.Fatalf("lines %d", n)
	}
	if e.count(`SELECT count(*) FROM files WHERE status = 'booked'`) != 1 {
		t.Fatalf("the large file was not matched and booked")
	}
	t.Logf("100 000 lines ingested and matched in %s", took)
	if took > 30*time.Second {
		t.Fatalf("took %s, want under 30s", took)
	}
}
