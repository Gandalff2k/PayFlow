//go:build integration

package renewals_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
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
	"github.com/Gandalff2k/PayFlow/internal/payments/card/cardtest"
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

type approveAll struct{}

func (approveAll) Check(context.Context, app.RiskRequest) (domain.Risk, error) {
	return domain.Risk{Decision: domain.RiskApprove}, nil
}

func TestRedeliveredRenewalChargesOnce(t *testing.T) {
	_, pool := pg.NewDatabase(t, migrations.Payments())
	mux := http.NewServeMux()
	banksim.New(banksim.Config{}, prometheus.NewRegistry()).Routes(mux)
	bankSrv := httptest.NewServer(mux)
	t.Cleanup(bankSrv.Close)
	endpoints := []bank.Endpoint{{Name: "bank_a", URL: bankSrv.URL + "/banks/bank_a"}}
	routes, err := bank.ParseRoutes("", endpoints)
	if err != nil {
		t.Fatal(err)
	}
	svc := app.NewService(pool, map[string]app.Bank{"bank_a": bank.NewClients(endpoints, time.Second, prometheus.NewRegistry())["bank_a"]},
		approveAll{}, &cardtest.Vault{}, app.Config{
			Routes: routes, Pricing: domain.Pricing{BPS: 290, FixedMinor: 30}, IdempotencyLease: 5 * time.Second,
			PaymentBudget: 3 * time.Second, InquirySchedule: []time.Duration{time.Second}, RiskTimeout: time.Second, VaultTimeout: time.Second,
		}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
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
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, bankSrv.URL+"/banks/bank_a/v1/charges/"+got.Attempts[0].ID.String(), nil)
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

// A renewal whose bank answers after the timeout: payments answers 202 (the consumer is done
// with the record), then inquiry captures the payment and payment.captured carries the renewal
// id billing waits for.
func TestRenewalOnASlowCardIsCapturedByInquiry(t *testing.T) {
	_, pool := pg.NewDatabase(t, migrations.Payments())
	mux := http.NewServeMux()
	banksim.New(banksim.Config{SlowDelay: 700 * time.Millisecond}, prometheus.NewRegistry()).Routes(mux)
	bankSrv := httptest.NewServer(mux)
	t.Cleanup(bankSrv.Close)
	endpoints := []bank.Endpoint{{Name: "bank_a", URL: bankSrv.URL + "/banks/bank_a"}}
	routes, err := bank.ParseRoutes("", endpoints)
	if err != nil {
		t.Fatal(err)
	}
	svc := app.NewService(pool, map[string]app.Bank{"bank_a": bank.NewClients(endpoints, 300*time.Millisecond, prometheus.NewRegistry())["bank_a"]},
		approveAll{}, &cardtest.Vault{}, app.Config{
			Routes: routes, Pricing: domain.Pricing{BPS: 290, FixedMinor: 30}, IdempotencyLease: 5 * time.Second,
			PaymentBudget: 2 * time.Second, InquirySchedule: []time.Duration{100 * time.Millisecond, 500 * time.Millisecond, 500 * time.Millisecond},
			RiskTimeout: time.Second, VaultTimeout: time.Second,
		}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	ctx, cancel := context.WithCancel(context.Background())
	recovery := svc.NewRecovery(app.RecoveryConfig{PollInterval: 20 * time.Millisecond, BatchSize: 10, Lease: 5 * time.Second},
		slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = recovery.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	due := contracts.RenewalDue{
		SubscriptionID: uuid.New(), RenewalID: uuid.New(), MerchantID: "m_sub", CustomerRef: "cus_1",
		CardToken: "tok_slow", Amount: money.New(999, money.USD), Period: 1, Attempt: 1,
	}
	data, _ := json.Marshal(due)
	value, _ := json.Marshal(contracts.Envelope{EventID: uuid.New(), Type: contracts.TypeRenewalDue, SchemaVersion: 1, Data: data})
	out, err := renewals.Handler{Payments: svc}.Handle(t.Context(), &kgo.Record{Value: value})
	if err != nil || out != kafka.Applied {
		t.Fatalf("a timed-out renewal is done for the consumer: %s %v", out, err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		var payload []byte
		err := pool.QueryRow(t.Context(), `SELECT payload FROM outbox WHERE headers->>'type' = $1`, contracts.TypePaymentCaptured).Scan(&payload)
		if err == nil {
			var env contracts.Envelope
			var captured contracts.PaymentCaptured
			if err = json.Unmarshal(payload, &env); err == nil {
				err = json.Unmarshal(env.Data, &captured)
			}
			if err != nil || captured.RenewalID == nil || *captured.RenewalID != due.RenewalID ||
				captured.Initiator != contracts.InitiatorMerchant || captured.Attempts != 1 {
				t.Fatalf("payment.captured: %+v %v", captured, err)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no payment.captured after the inquiries: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
