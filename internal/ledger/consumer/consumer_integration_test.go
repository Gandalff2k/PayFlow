//go:build integration

package consumer_test

import (
	"context"
	"encoding/json"
	"fmt"

	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/ledger/consumer"
	"github.com/Gandalff2k/PayFlow/internal/ledger/store"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/testinfra"
	"github.com/Gandalff2k/PayFlow/migrations"
)

var (
	pg *testinfra.Postgres
	kf *testinfra.Kafka
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	if pg, err = testinfra.StartPostgres(ctx); err == nil {
		kf, err = testinfra.StartKafka(ctx)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	kf.Stop()
	pg.Stop()
	os.Exit(code)
}

func envelope(t *testing.T, eventID, paymentID uuid.UUID, typ string, data any) []byte {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(contracts.Envelope{
		EventID: eventID, Type: typ, SchemaVersion: 1, AggregateID: paymentID, AggregateSeq: 1,
		CorrelationID: paymentID.String(), OccurredAt: time.Now().UTC(), Producer: "test", Data: raw,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func produce(t *testing.T, topic string, key string, values ...[]byte) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(kf.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	for _, v := range values {
		if err := cl.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Key: []byte(key), Value: v}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

func startConsumers(t *testing.T, pool *pgxpool.Pool, topic, dlq, group string, n int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for range n {
		c, err := kafka.NewConsumer(kafka.ConsumerConfig{
			Brokers: kf.Brokers[0], Group: group, Topics: map[string]string{topic: dlq},
			MaxAttempts: 3, BaseBackoff: 20 * time.Millisecond, HandlerTimeout: 5 * time.Second,
		}, consumer.Handler{Pool: pool}.Handle, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() { _ = c.Run(ctx) })
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func count(t *testing.T, pool *pgxpool.Pool, sql string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(), sql).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func balance(t *testing.T, pool *pgxpool.Pool, merchant string) int64 {
	t.Helper()
	bs, err := store.MerchantBalances(t.Context(), pool, merchant)
	if err != nil {
		t.Fatal(err)
	}
	if len(bs) == 0 {
		return 0
	}
	// What the merchant is owed in all: captures stay pending until a bank settles them.
	return bs[0].PendingMinor + bs[0].AvailableMinor
}

func TestDuplicatesPoisonAndBalances(t *testing.T) {
	_, pool := pg.NewDatabase(t, migrations.Ledger())
	topic := kf.NewTopic(t, "payments-events", 3)
	dlq := kf.NewTopic(t, "payments-events-dlq", 1)
	startConsumers(t, pool, topic, dlq, "ledger-"+uuid.NewString(), 1)

	pay, capturedID, refundedID := uuid.New(), uuid.New(), uuid.New()
	captured := envelope(t, capturedID, pay, contracts.TypePaymentCaptured, contracts.PaymentCaptured{
		PaymentID: pay, MerchantID: "m_1", Amount: money.New(1099, money.USD), Fee: money.New(62, money.USD), Bank: "bank_a",
	})
	refunded := envelope(t, refundedID, pay, contracts.TypePaymentRefunded, contracts.PaymentRefunded{
		PaymentID: pay, RefundID: uuid.New(), MerchantID: "m_1", Amount: money.New(500, money.USD),
		RefundedTotal: money.New(500, money.USD), Bank: "bank_a",
	})
	declined := envelope(t, uuid.New(), pay, contracts.TypePaymentDeclined, contracts.PaymentDeclined{PaymentID: pay})
	produce(t, topic, pay.String(), captured, captured, []byte("{not json"), declined, refunded)

	waitFor(t, "two postings", func() bool { return count(t, pool, `SELECT count(*) FROM postings`) == 2 })
	if got := balance(t, pool, "m_1"); got != 1099-62-500 {
		t.Fatalf("balance %d, want %d", got, 1099-62-500)
	}
	if n := count(t, pool, `SELECT count(*) FROM inbox`); n != 2 {
		t.Fatalf("inbox %d, want 2 (the duplicate is skipped)", n)
	}
	dead := kf.ReadAll(t, dlq, 1, 10*time.Second)
	if len(dead) != 1 || string(dead[0].Value) != "{not json" {
		t.Fatalf("dlq: %d records", len(dead))
	}
}

func TestTwoReplicasApplyEachEventOnce(t *testing.T) {
	_, pool := pg.NewDatabase(t, migrations.Ledger())
	topic := kf.NewTopic(t, "payments-events", 12)
	dlq := kf.NewTopic(t, "payments-events-dlq", 1)
	startConsumers(t, pool, topic, dlq, "ledger-"+uuid.NewString(), 2)

	const payments = 60
	for i := range payments {
		pay := uuid.New()
		produce(t, topic, pay.String(), envelope(t, uuid.New(), pay, contracts.TypePaymentCaptured, contracts.PaymentCaptured{
			PaymentID: pay, MerchantID: "m_2", Amount: money.New(int64(100+i), money.USD), Fee: money.New(10, money.USD), Bank: "bank_a",
		}))
	}
	waitFor(t, "all postings", func() bool { return count(t, pool, `SELECT count(*) FROM postings`) == payments })
	var want int64
	for i := range payments {
		want += int64(100+i) - 10
	}
	if got := balance(t, pool, "m_2"); got != want {
		t.Fatalf("balance %d, want %d", got, want)
	}
	if n := count(t, pool, `SELECT count(*) FROM (SELECT posting_id FROM entries GROUP BY posting_id HAVING sum(amount_minor) <> 0) x`); n != 0 {
		t.Fatalf("%d unbalanced postings", n)
	}
}
