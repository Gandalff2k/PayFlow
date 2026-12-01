//go:build integration

package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/ledger/httpapi"
	"github.com/Gandalff2k/PayFlow/internal/ledger/posting"
	"github.com/Gandalff2k/PayFlow/internal/ledger/store"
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

type ledger struct {
	t    *testing.T
	pool *pgxpool.Pool
	mux  *http.ServeMux
}

func newLedger(t *testing.T) ledger {
	_, pool := pg.NewDatabase(t, migrations.Ledger())
	mux := http.NewServeMux()
	httpapi.New(pool, slog.New(slog.DiscardHandler), prometheus.NewRegistry()).Routes(mux)
	return ledger{t: t, pool: pool, mux: mux}
}

func (l ledger) post(path string, body any) (int, string) {
	b, _ := json.Marshal(body)
	rec := httptest.NewRecorder()
	l.mux.ServeHTTP(rec, httptest.NewRequestWithContext(l.t.Context(), http.MethodPost, path, bytes.NewReader(b)))
	var out struct {
		Result string `json:"result"`
		Error  struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out.Result + out.Error.Code
}

func (l ledger) capture(merchant string, amount int64) {
	ctx := l.t.Context()
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		l.t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	p, _ := posting.Build(uuid.New(), uuid.New(), posting.KindPaymentCaptured, uuid.New(),
		posting.Entry{Account: posting.BankReceivable("bank_a"), Amount: money.New(amount, money.USD)},
		posting.Entry{Account: posting.MerchantAvailable(merchant), Amount: money.New(-amount, money.USD)})
	if err := store.Insert(ctx, tx, p); err != nil {
		l.t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		l.t.Fatal(err)
	}
}

func (l ledger) balance(merchant string) (available, reserved int64) {
	bs, err := store.MerchantBalances(l.t.Context(), l.pool, merchant)
	if err != nil || len(bs) != 1 {
		l.t.Fatalf("balances %v %v", bs, err)
	}
	return bs[0].AvailableMinor, bs[0].ReservedMinor
}

func (l ledger) sums() {
	var n int
	if err := l.pool.QueryRow(l.t.Context(), `SELECT count(*) FROM (SELECT currency FROM entries GROUP BY currency HAVING sum(amount_minor) <> 0) x`).Scan(&n); err != nil || n != 0 {
		l.t.Fatalf("ledger does not sum to zero: %d currencies off, %v", n, err)
	}
}

func freezeBody(pay uuid.UUID, merchant string, amount int64) map[string]any {
	return map[string]any{"payment_id": pay, "merchant_id": merchant, "amount": money.New(amount, money.USD)}
}

func TestFreezeThenReleaseOrDebit(t *testing.T) {
	l := newLedger(t)
	l.capture("m", 10_000)
	won, lost, pay := uuid.New(), uuid.New(), uuid.New()

	for _, c := range []struct {
		path string
		body any
		code int
		want string
	}{
		{"/v1/disputes/" + won.String() + "/release", nil, http.StatusConflict, "not_frozen"},
		{"/v1/disputes/" + won.String() + "/freeze", freezeBody(pay, "m", 3000), http.StatusOK, "applied"},
		{"/v1/disputes/" + won.String() + "/freeze", freezeBody(pay, "m", 3000), http.StatusOK, "repeat"},
		{"/v1/disputes/" + won.String() + "/freeze", freezeBody(pay, "m", 2999), http.StatusConflict, "freeze_mismatch"},
		{"/v1/disputes/" + won.String() + "/freeze", freezeBody(pay, "m", 0), http.StatusUnprocessableEntity, "invalid_request"},
		{"/v1/disputes/" + lost.String() + "/freeze", freezeBody(pay, "m", 2000), http.StatusOK, "applied"},
	} {
		if code, got := l.post(c.path, c.body); code != c.code || got != c.want {
			t.Fatalf("%s: %d %s, want %d %s", c.path, code, got, c.code, c.want)
		}
	}
	if a, r := l.balance("m"); a != 5000 || r != 5000 {
		t.Fatalf("after freezes: available %d reserved %d", a, r)
	}

	for _, c := range []struct {
		path string
		body any
		code int
		want string
	}{
		{"/v1/disputes/" + won.String() + "/release", nil, http.StatusOK, "applied"},
		{"/v1/disputes/" + won.String() + "/release", nil, http.StatusOK, "repeat"},
		{"/v1/disputes/" + won.String() + "/debit", map[string]any{"bank": "bank_a", "fee": money.New(1500, money.USD)}, http.StatusConflict, "already_settled"},
		{"/v1/disputes/" + lost.String() + "/debit", map[string]any{"bank": "bank_a", "fee": money.New(15, money.EUR)}, http.StatusUnprocessableEntity, "invalid_request"},
		{"/v1/disputes/" + lost.String() + "/debit", map[string]any{"bank": "bank_a", "fee": money.New(1500, money.USD)}, http.StatusOK, "applied"},
		{"/v1/disputes/" + lost.String() + "/debit", map[string]any{"bank": "bank_a", "fee": money.New(1500, money.USD)}, http.StatusOK, "repeat"},
		{"/v1/disputes/" + lost.String() + "/release", nil, http.StatusConflict, "already_settled"},
	} {
		if code, got := l.post(c.path, c.body); code != c.code || got != c.want {
			t.Fatalf("%s: %d %s, want %d %s", c.path, code, got, c.code, c.want)
		}
	}
	// 10000 captured; 3000 frozen and released; 2000 frozen and debited plus a 1500 fee.
	if a, r := l.balance("m"); a != 10_000-2000-1500 || r != 0 {
		t.Fatalf("after settlement: available %d reserved %d", a, r)
	}
	l.sums()
}

func TestConcurrentReleaseAndDebitSettleOnce(t *testing.T) {
	l := newLedger(t)
	for range 20 {
		d := uuid.New()
		if code, _ := l.post("/v1/disputes/"+d.String()+"/freeze", freezeBody(uuid.New(), "m", 100)); code != http.StatusOK {
			t.Fatalf("freeze: %d", code)
		}
		var wg sync.WaitGroup
		codes := make([]int, 2)
		wg.Go(func() { codes[0], _ = l.post("/v1/disputes/"+d.String()+"/release", nil) })
		wg.Go(func() {
			codes[1], _ = l.post("/v1/disputes/"+d.String()+"/debit", map[string]any{"bank": "bank_a", "fee": money.New(0, money.USD)})
		})
		wg.Wait()
		if (codes[0] == http.StatusOK) == (codes[1] == http.StatusOK) {
			t.Fatalf("release %d, debit %d: exactly one must win", codes[0], codes[1])
		}
	}
	var settles int
	_ = l.pool.QueryRow(t.Context(), `SELECT count(*) FROM postings WHERE kind IN ('dispute_release', 'dispute_debit')`).Scan(&settles)
	if settles != 20 {
		t.Fatalf("%d settlements, want 20", settles)
	}
	l.sums()
}
