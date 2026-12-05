//go:build integration

package app_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/keyring"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func testCustomers(t *testing.T) *app.Customers {
	t.Helper()
	k, err := keyring.Parse("k1:"+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32)), "k1")
	if err != nil {
		t.Fatal(err)
	}
	return app.NewCustomers(k, bytes.Repeat([]byte{4}, 32))
}

func chargeAs(t *testing.T, svc *app.Service, key, email string) app.PaymentJSON {
	t.Helper()
	req := charge(key, 1000, "tok_ok")
	req.Customer = domain.Customer{Email: email, IP: "10.0.0.9", DeviceID: "dev_" + key}
	resp, err := svc.Charge(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return decode[app.PaymentJSON](t, resp)
}

func get(t *testing.T, svc *app.Service, id uuid.UUID) app.PaymentJSON {
	t.Helper()
	p, found, err := svc.Get(t.Context(), "m_test", id)
	if err != nil || !found {
		t.Fatalf("get %s: %v %v", id, found, err)
	}
	return p
}

func TestCustomerIsSealedAndErased(t *testing.T) {
	e := setup(t, 0)
	svc := e.serviceWith(e.banks, approveAll, app.Config{IdempotencyLease: 5 * time.Second, Customers: testCustomers(t)})
	ctx := t.Context()

	first := chargeAs(t, svc, "c1", "Buyer@Example.com")
	second := chargeAs(t, svc, "c2", "buyer@example.com")
	other := chargeAs(t, svc, "c3", "someone@example.com")

	var stored string
	var version int
	if err := e.pool.QueryRow(ctx, `SELECT payload::text, schema_version FROM events WHERE stream_id = $1 AND version = 1`, first.ID).
		Scan(&stored, &version); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToLower(stored), "buyer@") || strings.Contains(stored, "10.0.0.9") || version != 2 {
		t.Fatalf("customer stored in the clear or at v%d: %s", version, stored)
	}
	if c := get(t, svc, first.ID).Customer; c.Email != "Buyer@Example.com" || c.DeviceID != "dev_c1" || c.Erased {
		t.Fatalf("opened customer: %+v", c)
	}
	var keys int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM subject_keys`).Scan(&keys); err != nil || keys != 2 {
		t.Fatalf("one key per customer: %d %v", keys, err)
	}

	resp, err := svc.Erase(ctx, "m_test", app.ErasureRequest{Email: "BUYER@example.com "})
	if err != nil {
		t.Fatal(err)
	}
	erasure := decode[app.ErasureJSON](t, resp)
	if resp.Status != http.StatusAccepted || erasure.Payments != 2 || erasure.Status != "pending" {
		t.Fatalf("erase: %d %s", resp.Status, resp.Body)
	}
	for _, id := range []uuid.UUID{first.ID, second.ID} {
		if c := get(t, svc, id).Customer; !c.Erased || c.Email != "" || c.DeviceID != "" {
			t.Fatalf("payment %s after erasure: %+v", id, c)
		}
		if p := get(t, svc, id); p.Status != domain.StatusCaptured || p.Amount != usd(1000) {
			t.Fatalf("erasure changed the payment: %+v", p)
		}
	}
	if c := get(t, svc, other.ID).Customer; c.Email != "someone@example.com" {
		t.Fatalf("other customer: %+v", c)
	}

	var data contracts.CustomerErased
	var payload []byte
	if err = e.pool.QueryRow(ctx, `SELECT payload->'data' FROM outbox WHERE topic = $1`, contracts.TopicCustomersEvents).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(payload, &data); err != nil {
		t.Fatal(err)
	}
	if data.ErasureID != erasure.ID || len(data.PaymentIDs) != 2 || strings.Contains(string(payload), "@") {
		t.Fatalf("customer.erased: %s", payload)
	}

	again, err := svc.Erase(ctx, "m_test", app.ErasureRequest{PaymentID: &second.ID})
	if err != nil {
		t.Fatal(err)
	}
	if decode[app.ErasureJSON](t, again).ID != erasure.ID {
		t.Fatalf("second erasure of the same customer: %s", again.Body)
	}
	if missing, err := svc.Erase(ctx, "m_test", app.ErasureRequest{Email: "nobody@example.com"}); err != nil || missing.Status != http.StatusNotFound {
		t.Fatalf("unknown customer: %v %s", err, missing.Body)
	}
	if bad, err := svc.Erase(ctx, "m_test", app.ErasureRequest{}); err != nil || bad.Status != http.StatusBadRequest {
		t.Fatalf("empty request: %v %s", err, bad.Body)
	}

	if err := svc.ErasureApplied(ctx, contracts.CustomerErasureApplied{ErasureID: erasure.ID, Service: "antifraud"}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if got, found, err := svc.GetErasure(ctx, "m_test", erasure.ID); err != nil || !found || got.Status != "done" {
		t.Fatalf("erasure status: %+v %v %v", got, found, err)
	}

	// The customer pays again: a new key, readable, and the old payments stay erased.
	back := chargeAs(t, svc, "c4", "buyer@example.com")
	if c := get(t, svc, back.ID).Customer; c.Email != "buyer@example.com" {
		t.Fatalf("customer after coming back: %+v", c)
	}
	if c := get(t, svc, first.ID).Customer; !c.Erased {
		t.Fatalf("old payment readable again: %+v", c)
	}
}

func TestLegacyEventsUpcastAndSeal(t *testing.T) {
	e := setup(t, 0)
	customers := testCustomers(t)
	svc := e.serviceWith(e.banks, approveAll, app.Config{IdempotencyLease: 5 * time.Second, Customers: customers})
	ctx := t.Context()
	p := chargeAs(t, svc, "legacy", "old@example.com")

	// Turn the stream into what the first event schemas wrote: plaintext customer, rule ids without versions.
	if _, err := e.pool.Exec(ctx, `
		UPDATE events SET schema_version = 1,
			payload = (payload - 'customer_sealed') || '{"customer": {"email": "old@example.com", "ip": "10.0.0.9"}}'
		WHERE stream_id = $1 AND type = 'PaymentCreated'`, p.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(ctx, `
		UPDATE events SET schema_version = 1, payload = '{"decision": "approve", "rules": ["device_card_velocity"], "score": 20}'
		WHERE stream_id = $1 AND type = 'RiskAssessed'`, p.ID); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`DELETE FROM subject_payments`, `DELETE FROM subject_keys`} {
		if _, err := e.pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}

	got := get(t, svc, p.ID)
	if got.Customer.Email != "old@example.com" || got.Risk == nil || len(got.Risk.Hits) != 1 ||
		got.Risk.Hits[0] != (domain.RuleHit{Rule: "device_card_velocity"}) || got.Risk.Rules[0] != "device_card_velocity" {
		t.Fatalf("legacy payment: customer %+v risk %+v", got.Customer, got.Risk)
	}
	for _, entry := range got.Timeline {
		if strings.Contains(string(entry.Data), "old@example.com") {
			t.Fatalf("timeline shows the customer: %s", entry.Data)
		}
	}

	log := slog.New(slog.DiscardHandler)
	if n, err := app.SealLegacy(ctx, e.pool, customers, log); err != nil || n != 1 {
		t.Fatalf("seal legacy: %d %v", n, err)
	}
	var stored string
	if err := e.pool.QueryRow(ctx, `SELECT payload::text FROM events WHERE stream_id = $1 AND version = 1 AND schema_version = 2`, p.ID).
		Scan(&stored); err != nil || strings.Contains(stored, "old@example.com") {
		t.Fatalf("sealed event: %s %v", stored, err)
	}
	if again := get(t, svc, p.ID); again.Customer.Email != "old@example.com" || !reflect.DeepEqual(again.Risk, got.Risk) {
		t.Fatalf("after sealing: %+v", again)
	}
	if n, err := app.SealLegacy(ctx, e.pool, customers, log); err != nil || n != 0 {
		t.Fatalf("second run: %d %v", n, err)
	}
	if resp, err := svc.Erase(ctx, "m_test", app.ErasureRequest{Email: "old@example.com"}); err != nil || resp.Status != http.StatusAccepted {
		t.Fatalf("erase a sealed legacy customer: %v %s", err, resp.Body)
	}
	if c := get(t, svc, p.ID).Customer; !c.Erased {
		t.Fatalf("legacy customer not erased: %+v", c)
	}
}

func TestRebuildViews(t *testing.T) {
	e := setup(t, 0)
	svc := e.serviceWith(e.banks, approveAll, app.Config{IdempotencyLease: 5 * time.Second})
	ctx := t.Context()
	var ids []uuid.UUID
	for _, key := range []string{"v1", "v2", "v3"} {
		ids = append(ids, decode[app.PaymentJSON](t, mustCharge(t, svc, charge(key, 1000, "tok_ok"))).ID)
	}
	if _, err := svc.Refund(ctx, app.RefundRequest{MerchantID: "m_test", IdempotencyKey: "rf", PaymentID: ids[1], Amount: ptr(usd(300))}); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	rebuild := func(check bool) app.RebuildStats {
		t.Helper()
		stats, err := app.RebuildViews(ctx, e.pool, check, 2, log, prometheus.NewRegistry())
		if err != nil {
			t.Fatal(err)
		}
		return stats
	}
	if s := rebuild(true); s.Differ != 0 || s.Streams != 3 {
		t.Fatalf("clean views reported: %+v", s)
	}

	// A projection bug: a wrong status and a lost bank, a payment missing, its refund missing,
	// and a row that is ahead of the stream (as if a live append just wrote it).
	for _, q := range []struct {
		sql string
		id  uuid.UUID
	}{
		{`UPDATE payment_view SET status = 'processing', bank = NULL WHERE id = $1`, ids[0]},
		{`DELETE FROM refund_view WHERE payment_id = $1`, ids[1]},
		{`DELETE FROM payment_view WHERE id = $1`, ids[1]},
		{`UPDATE payment_view SET version = 99, status = 'refunded' WHERE id = $1`, ids[2]},
	} {
		if _, err := e.pool.Exec(ctx, q.sql, q.id); err != nil {
			t.Fatal(err)
		}
	}
	if s := rebuild(true); s.Differ != 2 {
		t.Fatalf("check: %+v", s)
	}
	if s := rebuild(false); s.Updated != 2 || s.Failed != 0 {
		t.Fatalf("rebuild: %+v", s)
	}
	if s := rebuild(true); s.Differ != 0 {
		t.Fatalf("after rebuild: %+v", s)
	}
	list, err := svc.List(ctx, "m_test", "bank_a", nil, 10)
	if err != nil || len(list) != 3 {
		t.Fatalf("list by bank: %d %v", len(list), err)
	}
	var status string
	var version int
	if err := e.pool.QueryRow(ctx, `SELECT status, version FROM payment_view WHERE id = $1`, ids[2]).Scan(&status, &version); err != nil ||
		status != "refunded" || version != 99 {
		t.Fatalf("rebuild moved a row back: %s v%d %v", status, version, err)
	}
}

func TestSnapshotsMatchReplay(t *testing.T) {
	e := setup(t, 0)
	svc := e.serviceWith(e.banks, approveAll, app.Config{IdempotencyLease: 5 * time.Second, SnapshotEvery: 3})
	ctx := t.Context()
	p := decode[app.PaymentJSON](t, mustCharge(t, svc, charge("snap", 1000, "tok_ok")))
	for i := range 4 {
		key := "r" + string(rune('a'+i))
		if _, err := svc.Refund(ctx, app.RefundRequest{MerchantID: "m_test", IdempotencyKey: key, PaymentID: p.ID, Amount: ptr(usd(100))}); err != nil {
			t.Fatal(err)
		}
		write, full, err := app.StateForTest(ctx, svc, p.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(write, full) {
			t.Fatalf("after refund %d:\nsnapshot %+v\nreplay   %+v", i, write, full)
		}
	}
	var version int
	if err := e.pool.QueryRow(ctx, `SELECT version FROM snapshots WHERE stream_id = $1`, p.ID).Scan(&version); err != nil || version < 9 {
		t.Fatalf("snapshot version %d: %v", version, err)
	}
	// A snapshot of an older format is ignored, not misread.
	if _, err := e.pool.Exec(ctx, `UPDATE snapshots SET schema_version = 0, state = '{"payment": {"Status": "bogus"}}'`); err != nil {
		t.Fatal(err)
	}
	write, full, err := app.StateForTest(ctx, svc, p.ID)
	if err != nil || !reflect.DeepEqual(write, full) || write.Refunded != money.New(400, money.USD) {
		t.Fatalf("stale snapshot used: %+v %v", write, err)
	}
}

func mustCharge(t *testing.T, svc *app.Service, req app.ChargeRequest) app.Response {
	t.Helper()
	resp, err := svc.Charge(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func ptr[T any](v T) *T { return &v }

func TestSealedCustomerMovedToAnotherPaymentDoesNotOpen(t *testing.T) {
	e := setup(t, 0)
	svc := e.serviceWith(e.banks, approveAll, app.Config{IdempotencyLease: 5 * time.Second, Customers: testCustomers(t)})
	from := chargeAs(t, svc, "from", "a@example.com")
	to := chargeAs(t, svc, "to", "b@example.com")
	if _, err := e.pool.Exec(t.Context(), `
		UPDATE events SET payload = jsonb_set(payload, '{customer_sealed}',
			(SELECT payload->'customer_sealed' FROM events WHERE stream_id = $1 AND version = 1))
		WHERE stream_id = $2 AND version = 1`, from.ID, to.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := svc.Get(t.Context(), "m_test", to.ID); err == nil {
		t.Fatal("a sealed customer opened under another payment's id")
	}
}

// Rebuilds run while refunds append to the same payment: no rebuild ever writes an older row over
// a newer one, and the view ends equal to the stream.
func TestRebuildRacingLiveAppends(t *testing.T) {
	e := setup(t, 0)
	svc := e.serviceWith(e.banks, approveAll, app.Config{IdempotencyLease: 5 * time.Second})
	ctx := t.Context()
	p := decode[app.PaymentJSON](t, mustCharge(t, svc, charge("race", 10_000, "tok_ok")))
	log := slog.New(slog.DiscardHandler)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var lastSeen atomic.Int64
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := app.RebuildViews(ctx, e.pool, false, 10, log, prometheus.NewRegistry()); err != nil {
				t.Error(err)
				return
			}
			var v int64
			if err := e.pool.QueryRow(ctx, `SELECT version FROM payment_view WHERE id = $1`, p.ID).Scan(&v); err != nil {
				t.Error(err)
				return
			}
			if prev := lastSeen.Swap(v); v < prev {
				t.Errorf("view moved back from v%d to v%d", prev, v)
			}
		}
	})
	for i := range 15 {
		if _, err := svc.Refund(ctx, app.RefundRequest{MerchantID: "m_test", IdempotencyKey: fmt.Sprint("rr-", i), PaymentID: p.ID, Amount: ptr(usd(100))}); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	if s, err := app.RebuildViews(ctx, e.pool, true, 10, log, prometheus.NewRegistry()); err != nil || s.Differ != 0 {
		t.Fatalf("after the race: %+v %v", s, err)
	}
}
