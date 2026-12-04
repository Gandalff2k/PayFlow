//go:build integration

package invariants_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Gandalff2k/PayFlow/internal/banksim"
	"github.com/Gandalff2k/PayFlow/internal/invariants"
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

type world struct {
	payments, ledger *pgxpool.Pool
	captures         []banksim.Capture
	bankStarted      time.Time
}

func (w *world) payment(t *testing.T, status string, age time.Duration) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := w.payments.Exec(t.Context(), `
		INSERT INTO payment_view (id, merchant_id, status, amount_minor, currency, version, created_at, updated_at)
		VALUES ($1, 'm', $2, 1000, 'USD', 3, now() - $3 * interval '1 second', now() - $3 * interval '1 second')`,
		id, status, int(age.Seconds()))
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (w *world) post(t *testing.T, id uuid.UUID, amounts ...int64) {
	t.Helper()
	posting := uuid.New()
	if _, err := w.ledger.Exec(t.Context(), `INSERT INTO postings (id, source_event_id, kind, payment_id) VALUES ($1, $2, 'payment_captured', $3)`,
		posting, uuid.New(), id); err != nil {
		t.Fatal(err)
	}
	for _, a := range amounts {
		if _, err := w.ledger.Exec(t.Context(), `INSERT INTO entries (posting_id, account, currency, amount_minor) VALUES ($1, 'x', 'USD', $2)`,
			posting, a); err != nil {
			t.Fatal(err)
		}
	}
}

func (w *world) capture(id uuid.UUID) {
	w.captures = append(w.captures, banksim.Capture{Bank: "bank_a", BankRef: uuid.NewString(), Reference: id.String(), Amount: money.New(1000, money.USD)})
}

func (w *world) run(t *testing.T) map[string]int {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(rw).Encode(map[string]any{"captures": w.captures, "started": w.bankStarted})
	}))
	defer srv.Close()
	results, err := invariants.Run(t.Context(), invariants.Config{
		Payments: w.payments, Ledger: w.ledger, Outboxes: map[string]*pgxpool.Pool{"payments": w.payments},
		BankSim: srv.URL, StuckAfter: time.Minute, OutboxLag: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int{}
	for _, r := range results {
		out[r.Check] = r.Count
	}
	return out
}

func TestEachCheckFindsItsViolation(t *testing.T) {
	_, payments := pg.NewDatabase(t, migrations.Payments())
	_, ledger := pg.NewDatabase(t, migrations.Ledger())
	w := &world{payments: payments, ledger: ledger}

	good := w.payment(t, "captured", 0)
	w.capture(good)
	w.post(t, good, 1000, -1000)
	w.payment(t, "declined", time.Hour)
	for check, n := range w.run(t) {
		if n != 0 {
			t.Fatalf("clean world: %s = %d", check, n)
		}
	}

	twice := w.payment(t, "captured", 0)
	w.capture(twice)
	w.capture(twice)
	w.post(t, twice, 1000, -1000)
	bankOnly := w.payment(t, "declined", 0)
	w.capture(bankOnly)
	unposted := w.payment(t, "captured", 0)
	w.capture(unposted)
	w.post(t, good, 5) // a second, unbalanced capture posting of one payment
	w.payment(t, "processing", 10*time.Minute)
	if _, err := payments.Exec(t.Context(), `
		INSERT INTO outbox (topic, key, payload, headers, created_at) VALUES ('t', 'k', '{}', '{}', now() - interval '5 minutes')`); err != nil {
		t.Fatal(err)
	}

	want := map[string]int{
		"no payment captured twice at the banks":          1,
		"bank captures and charged payments match":        1,
		"every charged payment posted once in the ledger": 2,
		"ledger entries sum to zero per currency":         1,
		"no payment stuck processing or waiting for 3DS":  1,
		"payments outbox drained":                         1,
	}
	if got := w.run(t); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
}

// bank-sim keeps captures in memory: after it restarts, payments charged before are not at the
// bank, and that is no violation. One charged after the restart and missing still is.
func TestBankRestartForgetsEarlierCaptures(t *testing.T) {
	_, payments := pg.NewDatabase(t, migrations.Payments())
	_, ledger := pg.NewDatabase(t, migrations.Ledger())
	w := &world{payments: payments, ledger: ledger, bankStarted: time.Now().Add(-time.Minute)}

	before := w.payment(t, "captured", time.Hour)
	w.post(t, before, 1000, -1000)
	if n := w.run(t)["bank captures and charged payments match"]; n != 0 {
		t.Fatalf("a payment from before the restart counted as missing at the bank: %d", n)
	}
	after := w.payment(t, "captured", 0)
	w.post(t, after, 1000, -1000)
	if n := w.run(t)["bank captures and charged payments match"]; n != 1 {
		t.Fatalf("a payment from after the restart missing at the bank: got %d violations, want 1", n)
	}
}
