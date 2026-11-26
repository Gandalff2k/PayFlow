//go:build integration

package renewals_test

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
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/banksim"
	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/renewals"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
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

func TestRedeliveredRenewalChargesOnce(t *testing.T) {
	_, pool := pg.NewDatabase(t, migrations.Payments())
	mux := http.NewServeMux()
	banksim.New(banksim.Config{}, prometheus.NewRegistry()).Routes(mux)
	bankSrv := httptest.NewServer(mux)
	t.Cleanup(bankSrv.Close)
	svc := app.NewService(pool, bank.NewClient(bankSrv.URL, time.Second, prometheus.NewRegistry()), app.Config{
		BankName: "bank_a", Pricing: domain.Pricing{BPS: 290, FixedMinor: 30}, IdempotencyLease: 5 * time.Second,
	})
	h := renewals.Handler{Payments: svc}

	due := contracts.RenewalDue{
		SubscriptionID: uuid.New(), RenewalID: uuid.New(), MerchantID: "m_sub", CustomerRef: "cus_1",
		CardToken: "tok_ok", Amount: money.New(999, money.USD), Period: 2, Attempt: 1,
	}
	data, _ := json.Marshal(due)
	value, _ := json.Marshal(contracts.Envelope{EventID: uuid.New(), Type: contracts.TypeRenewalDue, SchemaVersion: 1, Data: data})
	rec := &kgo.Record{Value: value}

	first, err := h.Handle(t.Context(), rec)
	if err != nil || first != kafka.Applied {
		t.Fatalf("first: %s %v", first, err)
	}
	second, err := h.Handle(t.Context(), rec)
	if err != nil || second != kafka.Duplicate {
		t.Fatalf("redelivery: %s %v", second, err)
	}

	var payments int
	var initiator string
	var payload []byte
	if err = pool.QueryRow(t.Context(), `SELECT count(*) FROM payment_view`).Scan(&payments); err != nil {
		t.Fatal(err)
	}
	if err = pool.QueryRow(t.Context(), `SELECT payload FROM outbox`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var env contracts.Envelope
	var captured contracts.PaymentCaptured
	if err = json.Unmarshal(payload, &env); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(env.Data, &captured); err != nil {
		t.Fatal(err)
	}
	initiator = captured.Initiator
	if payments != 1 || initiator != contracts.InitiatorMerchant ||
		captured.RenewalID == nil || *captured.RenewalID != due.RenewalID || *captured.SubscriptionID != due.SubscriptionID {
		t.Fatalf("payments %d, captured %+v", payments, captured)
	}

	got, found, err := svc.Get(t.Context(), due.MerchantID, captured.PaymentID)
	if err != nil || !found {
		t.Fatalf("get payment: %v %v", found, err)
	}
	var started struct {
		AttemptID uuid.UUID `json:"attempt_id"`
	}
	if err = json.Unmarshal(got.Timeline[1].Data, &started); err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, bankSrv.URL+"/v1/charges/"+started.AttemptID.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var charged struct {
		Requests int `json:"requests"`
	}
	if err = json.NewDecoder(resp.Body).Decode(&charged); err != nil || charged.Requests != 1 {
		t.Fatalf("bank-sim saw %d charge requests for the attempt, want 1 (%v)", charged.Requests, err)
	}

	other, err := h.Handle(t.Context(), &kgo.Record{Value: []byte(`{"type":"subscription.renewed","schema_version":1}`)})
	if err != nil || other != kafka.Ignored {
		t.Fatalf("other type: %s %v", other, err)
	}
}
