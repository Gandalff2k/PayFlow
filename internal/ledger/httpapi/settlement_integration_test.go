//go:build integration

package httpapi_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/ledger/posting"
	"github.com/Gandalff2k/PayFlow/internal/ledger/store"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func (l ledger) get(path string, out any) int {
	rec := httptest.NewRecorder()
	l.mux.ServeHTTP(rec, httptest.NewRequestWithContext(l.t.Context(), http.MethodGet, path, nil))
	if out != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			l.t.Fatalf("GET %s: %d %s", path, rec.Code, rec.Body)
		}
	}
	return rec.Code
}

func (l ledger) postJSON(path string, body, out any) int {
	b, _ := json.Marshal(body)
	rec := httptest.NewRecorder()
	l.mux.ServeHTTP(rec, httptest.NewRequestWithContext(l.t.Context(), http.MethodPost, path, bytes.NewReader(b)))
	if out != nil {
		_ = json.Unmarshal(rec.Body.Bytes(), out)
	}
	return rec.Code
}

func (l ledger) insert(p posting.Posting, err error) {
	l.t.Helper()
	if err != nil {
		l.t.Fatal(err)
	}
	tx, err := l.pool.Begin(l.t.Context())
	if err != nil {
		l.t.Fatal(err)
	}
	if err := store.Insert(l.t.Context(), tx, p); err != nil {
		l.t.Fatal(err)
	}
	if err := tx.Commit(l.t.Context()); err != nil {
		l.t.Fatal(err)
	}
}

// captured books a capture the way the payments consumer does and returns the payment id.
func (l ledger) captured(merchant, bank string, amount, fee int64) uuid.UUID {
	pay := uuid.New()
	l.insert(posting.Captured(uuid.New(), uuid.New(), contracts.PaymentCaptured{
		PaymentID: pay, MerchantID: merchant, Amount: money.New(amount, money.USD), Fee: money.New(fee, money.USD), Bank: bank,
	}))
	return pay
}

func (l ledger) balances(merchant string) store.Balance {
	bs, err := store.MerchantBalances(l.t.Context(), l.pool, merchant)
	if err != nil || len(bs) != 1 {
		l.t.Fatalf("balances %v %v", bs, err)
	}
	return bs[0]
}

func (l ledger) account(account string) int64 {
	var sum int64
	if err := l.pool.QueryRow(l.t.Context(), `SELECT coalesce(sum(amount_minor), 0) FROM entries WHERE account = $1`, account).Scan(&sum); err != nil {
		l.t.Fatal(err)
	}
	return sum
}

type feedPage struct {
	Items []store.ReceivableItem `json:"items"`
	Next  string                 `json:"next"`
}

func TestReceivableFeedSettlementAndReleases(t *testing.T) {
	l := newLedger(t)
	p1 := l.captured("m", "bank_a", 1000, 30)
	p2 := l.captured("m", "bank_a", 2000, 60)
	l.captured("m", "bank_b", 500, 15)
	refundID := uuid.New()
	l.insert(posting.Refunded(uuid.New(), uuid.New(), contracts.PaymentRefunded{
		PaymentID: p2, RefundID: refundID, MerchantID: "m", Amount: money.New(400, money.USD), Bank: "bank_a",
	}))

	if b := l.balances("m"); b.PendingMinor != 970+1940+485 || b.AvailableMinor != -400 {
		t.Fatalf("after captures and a refund: %+v", b)
	}

	var page feedPage
	if code := l.get("/v1/banks/bank_a/receivable-items?limit=2", &page); code != http.StatusOK || len(page.Items) != 2 {
		t.Fatalf("first page: %d %+v", code, page)
	}
	if page.Items[0].ExternalRef != p1.String() || page.Items[0].AmountMinor != 1000 || page.Items[0].Kind != posting.KindPaymentCaptured {
		t.Fatalf("first item: %+v", page.Items[0])
	}
	var rest feedPage
	l.get("/v1/banks/bank_a/receivable-items?after="+page.Next, &rest)
	if len(rest.Items) != 1 || rest.Items[0].ExternalRef != refundID.String() || rest.Items[0].AmountMinor != -400 {
		t.Fatalf("second page: %+v", rest)
	}
	if rest.Items[0].Seq <= page.Items[1].Seq {
		t.Fatalf("feed out of seq order: %+v then %+v", page.Items, rest.Items)
	}

	// bank_a pays 3000 − 400 gross, keeps 45 as its fee.
	totals := map[string]any{"bank": "bank_a", "totals": []map[string]any{{"currency": "USD", "gross": 2600, "fee": 45, "net": 2555}}}
	var res struct {
		Result string `json:"result"`
	}
	if code := l.postJSON("/v1/settlements/file-1", totals, &res); code != http.StatusOK || res.Result != "applied" {
		t.Fatalf("settle: %d %s", code, res.Result)
	}
	if code := l.postJSON("/v1/settlements/file-1", totals, &res); code != http.StatusOK || res.Result != "repeat" {
		t.Fatalf("repeat: %d %s", code, res.Result)
	}
	other := map[string]any{"bank": "bank_a", "totals": []map[string]any{{"currency": "USD", "gross": 2600, "fee": 46, "net": 2554}}}
	if code := l.postJSON("/v1/settlements/file-1", other, nil); code != http.StatusConflict {
		t.Fatalf("other totals: %d", code)
	}
	if got := l.account(posting.BankReceivable("bank_a")); got != 0 {
		t.Fatalf("bank_a receivable after its file %d", got)
	}
	if got := l.account(posting.PlatformCash); got != 2555 {
		t.Fatalf("cash %d", got)
	}
	var after feedPage
	l.get("/v1/banks/bank_a/receivable-items?after="+rest.Next, &after)
	if len(after.Items) != 0 {
		t.Fatalf("settlement postings must stay out of the feed: %+v", after.Items)
	}

	unknown := uuid.New()
	var rel struct {
		Released []uuid.UUID `json:"released"`
		Already  []uuid.UUID `json:"already"`
		Unknown  []uuid.UUID `json:"unknown"`
	}
	if code := l.postJSON("/v1/settlements/file-1/releases", map[string]any{"payment_ids": []uuid.UUID{p1, unknown, p1}}, &rel); code != http.StatusOK ||
		len(rel.Released) != 1 || len(rel.Unknown) != 1 || len(rel.Already) != 0 {
		t.Fatalf("release: %d %+v", code, rel)
	}
	l.postJSON("/v1/settlements/file-1/releases", map[string]any{"payment_ids": []uuid.UUID{p1, p2}}, &rel)
	if len(rel.Released) != 1 || rel.Released[0] != p2 || len(rel.Already) != 1 || rel.Already[0] != p1 {
		t.Fatalf("second release: %+v", rel)
	}
	if b := l.balances("m"); b.PendingMinor != 485 || b.AvailableMinor != 970+1940-400 {
		t.Fatalf("after releases: %+v", b)
	}
	if code := l.postJSON("/v1/settlements/file-1/releases", map[string]any{"payment_ids": make([]uuid.UUID, 501)}, nil); code != http.StatusUnprocessableEntity {
		t.Fatalf("a batch over 500: %d", code)
	}
	l.sums()
}

func TestFeedWaitsForATransactionThatCommitsLate(t *testing.T) {
	l := newLedger(t)
	ctx := t.Context()
	late, err := l.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = late.Rollback(ctx) }()
	latePay := uuid.New()
	p, _ := posting.Captured(uuid.New(), uuid.New(), contracts.PaymentCaptured{
		PaymentID: latePay, MerchantID: "m", Amount: money.New(100, money.USD), Fee: money.Zero(money.USD), Bank: "bank_a",
	})
	if err := store.Insert(ctx, late, p); err != nil {
		t.Fatal(err)
	}
	// Takes a higher seq and commits first.
	l.captured("m", "bank_a", 200, 0)

	var page feedPage
	l.get("/v1/banks/bank_a/receivable-items", &page)
	if len(page.Items) != 0 {
		t.Fatalf("the feed passed a running transaction: %+v", page.Items)
	}
	if err := late.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	l.get("/v1/banks/bank_a/receivable-items", &page)
	if len(page.Items) != 2 || page.Items[0].ExternalRef != latePay.String() {
		t.Fatalf("after commit: %+v", page.Items)
	}
}

func TestPayoutReserveCompleteCancel(t *testing.T) {
	l := newLedger(t)
	pay := l.captured("m", "bank_a", 1000, 0)
	l.postJSON("/v1/settlements/f/releases", map[string]any{"payment_ids": []uuid.UUID{pay}}, nil)

	type reserved struct {
		Result string       `json:"result"`
		Amount money.Amount `json:"amount"`
		Error  struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	reserve := func(id uuid.UUID, merchant string) (int, reserved) {
		var out reserved
		code := l.postJSON("/v1/payouts/"+id.String()+"/reserve", map[string]any{"merchant_id": merchant, "currency": "USD"}, &out)
		return code, out
	}
	paid, failed := uuid.New(), uuid.New()
	if code, r := reserve(paid, "m"); code != http.StatusOK || r.Amount.Minor != 1000 || r.Result != "applied" {
		t.Fatalf("reserve: %d %+v", code, r)
	}
	if code, r := reserve(paid, "m"); code != http.StatusOK || r.Amount.Minor != 1000 || r.Result != "repeat" {
		t.Fatalf("repeat reserve: %d %+v", code, r)
	}
	if code, r := reserve(failed, "m"); code != http.StatusConflict || r.Error.Code != "nothing_to_pay" {
		t.Fatalf("nothing left: %d %+v", code, r)
	}
	if b := l.balances("m"); b.AvailableMinor != 0 || b.InTransitMinor != 1000 {
		t.Fatalf("after reserve: %+v", b)
	}
	if code, _ := l.post("/v1/payouts/"+failed.String()+"/complete", nil); code != http.StatusConflict {
		t.Fatalf("complete without reserve: %d", code)
	}
	if code, got := l.post("/v1/payouts/"+paid.String()+"/complete", nil); code != http.StatusOK || got != "applied" {
		t.Fatalf("complete: %d %s", code, got)
	}
	if code, got := l.post("/v1/payouts/"+paid.String()+"/cancel", nil); code != http.StatusConflict || got != "already_settled" {
		t.Fatalf("cancel after complete: %d %s", code, got)
	}
	if b := l.balances("m"); b.AvailableMinor != 0 || b.InTransitMinor != 0 || l.account(posting.PlatformCash) != -1000 {
		t.Fatalf("after complete: %+v", b)
	}

	pay2 := l.captured("m", "bank_a", 300, 0)
	l.postJSON("/v1/settlements/f/releases", map[string]any{"payment_ids": []uuid.UUID{pay2}}, nil)
	again := uuid.New()
	reserve(again, "m")
	if code, got := l.post("/v1/payouts/"+again.String()+"/cancel", nil); code != http.StatusOK || got != "applied" {
		t.Fatalf("cancel: %d %s", code, got)
	}
	if b := l.balances("m"); b.AvailableMinor != 300 || b.InTransitMinor != 0 {
		t.Fatalf("after cancel: %+v", b)
	}
	var list struct {
		Balances []store.Payable `json:"balances"`
	}
	l.get("/v1/balances?available_above=0", &list)
	if len(list.Balances) != 1 || list.Balances[0].MerchantID != "m" || list.Balances[0].AvailableMinor != 300 {
		t.Fatalf("payable list: %+v", list)
	}
	l.sums()
}

// A refund lands while payouts race for the same merchant: together they never reserve more than
// was available, and each reserve sees the balance the one before it left.
func TestReleaseReportsACaptureThatWasNeverPending(t *testing.T) {
	l := newLedger(t)
	pending := l.captured("m", "bank_a", 1000, 30)
	old := uuid.New()
	// A capture booked by the rule from before settlement files: straight to available.
	l.insert(posting.Build(uuid.New(), uuid.New(), posting.KindPaymentCaptured, old,
		posting.Entry{Account: posting.BankReceivable("bank_a"), Amount: money.New(500, money.USD)},
		posting.Entry{Account: posting.MerchantAvailable("m"), Amount: money.New(-500, money.USD)},
	))
	var rel struct {
		Released   []uuid.UUID `json:"released"`
		NotPending []uuid.UUID `json:"not_pending"`
	}
	if code := l.postJSON("/v1/settlements/file-1/releases", map[string]any{"payment_ids": []uuid.UUID{old, pending}}, &rel); code != http.StatusOK ||
		len(rel.Released) != 1 || rel.Released[0] != pending || len(rel.NotPending) != 1 || rel.NotPending[0] != old {
		t.Fatalf("release: %d %+v", code, rel)
	}
	if b := l.balances("m"); b.PendingMinor != 0 || b.AvailableMinor != 970+500 {
		t.Fatalf("balances %+v", b)
	}
	l.sums()
}

// A refund is not under the payout lock, so it can still take available below zero after a
// reserve read it; what the lock guarantees is that two reserves never take the same money.
func TestConcurrentReservesNeverTakeTheSameMoneyTwice(t *testing.T) {
	l := newLedger(t)
	var pays []uuid.UUID
	for range 10 {
		pays = append(pays, l.captured("m", "bank_a", 100, 0))
	}
	l.postJSON("/v1/settlements/f/releases", map[string]any{"payment_ids": pays}, nil)

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		total int64
	)
	for range 8 {
		wg.Go(func() {
			var out struct {
				Amount money.Amount `json:"amount"`
			}
			if code := l.postJSON("/v1/payouts/"+uuid.NewString()+"/reserve", map[string]any{"merchant_id": "m", "currency": "USD"}, &out); code == http.StatusOK {
				mu.Lock()
				total += out.Amount.Minor
				mu.Unlock()
			}
		})
	}
	wg.Go(func() {
		l.insert(posting.Refunded(uuid.New(), uuid.New(), contracts.PaymentRefunded{
			PaymentID: pays[0], RefundID: uuid.New(), MerchantID: "m", Amount: money.New(100, money.USD), Bank: "bank_a",
		}))
	})
	wg.Wait()
	b := l.balances("m")
	if total > 1000 || b.InTransitMinor != total || b.AvailableMinor != 1000-100-total {
		t.Fatalf("reserved %d in total, balances %+v", total, b)
	}
	l.sums()
}
