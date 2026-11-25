//go:build integration

package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/platform/db"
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

// flakyProducer drops a share of records with an error instead of sending them. Each relay has its
// own, called from one goroutine, so rnd needs no lock.
type flakyProducer struct {
	real     *kgo.Client
	failRate float64
	rnd      *rand.Rand
}

func (f *flakyProducer) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	var send []*kgo.Record
	var out kgo.ProduceResults
	for _, r := range rs {
		if f.rnd.Float64() < f.failRate {
			out = append(out, kgo.ProduceResult{Record: r, Err: errors.New("injected produce failure")})
		} else {
			send = append(send, r)
		}
	}
	if len(send) > 0 {
		out = append(out, f.real.ProduceSync(ctx, send...)...)
	}
	return out
}

type testEvent struct {
	Key string `json:"key"`
	Seq int    `json:"seq"`
}

func TestRelaysKeepPerKeyOrderUnderFailures(t *testing.T) {
	const (
		keys      = 50
		perKey    = 10
		relays    = 3
		batchSize = 20
	)
	ctx := t.Context()
	_, pool := pg.NewDatabase(t, migrations.Payments())
	topic := kf.NewTopic(t, "relay-order", 12)

	client, err := kgo.NewClient(kgo.SeedBrokers(kf.Brokers...), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	runCtx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	var cutOff atomic.Bool
	for i := range relays {
		r := NewRelay(pool, &flakyProducer{real: client, failRate: 0.2, rnd: rand.New(rand.NewPCG(uint64(i), 7))}, //nolint:gosec // failure injection, not security
			RelayConfig{PollInterval: 20 * time.Millisecond, BatchSize: batchSize, PublishTimeout: 5 * time.Second},
			slog.New(slog.NewTextHandler(io.Discard, nil)), prometheus.NewRegistry())
		if i == 0 {
			// Records are acked by Kafka, then this relay's connection dies before it marks them:
			// another relay must publish them again, before the key's next event.
			r.afterProduce = func(ctx context.Context, tx pgx.Tx) {
				if cutOff.CompareAndSwap(false, true) {
					_, _ = tx.Exec(ctx, `SELECT pg_terminate_backend(pg_backend_pid())`)
				}
			}
		}
		wg.Go(func() { _ = r.Run(runCtx) })
	}

	for seq := range perKey {
		for k := range keys {
			payload, _ := json.Marshal(testEvent{Key: fmt.Sprint("key-", k), Seq: seq})
			if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
				return Write(ctx, tx, Message{Topic: topic, Key: fmt.Sprint("key-", k), Payload: payload, Headers: map[string]string{"seq": fmt.Sprint(seq)}})
			}); err != nil {
				t.Fatal(err)
			}
		}
	}

	deadline := time.Now().Add(60 * time.Second)
	for {
		var left int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&left); err != nil {
			t.Fatal(err)
		}
		if left == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d rows still unpublished", left)
		}
		time.Sleep(50 * time.Millisecond)
	}
	stop()
	wg.Wait()
	if !cutOff.Load() {
		t.Fatal("the connection cut-off never happened")
	}

	records := kf.ReadAll(t, topic, keys*perKey, 30*time.Second)
	if len(records) < keys*perKey {
		t.Fatalf("got %d records, want at least %d", len(records), keys*perKey)
	}
	firstSeen := map[string][]int{}
	seen := map[string]map[int]bool{}
	for _, rec := range records {
		var e testEvent
		if err := json.Unmarshal(rec.Value, &e); err != nil {
			t.Fatal(err)
		}
		if string(rec.Key) != e.Key {
			t.Fatalf("record key %q carries event of %q", rec.Key, e.Key)
		}
		if seen[e.Key] == nil {
			seen[e.Key] = map[int]bool{}
		}
		if !seen[e.Key][e.Seq] {
			seen[e.Key][e.Seq] = true
			firstSeen[e.Key] = append(firstSeen[e.Key], e.Seq)
		}
	}
	for k := range keys {
		key := fmt.Sprint("key-", k)
		order := firstSeen[key]
		if len(order) != perKey {
			t.Fatalf("%s: %d distinct events delivered, want %d", key, len(order), perKey)
		}
		for i, seq := range order {
			if seq != i {
				t.Fatalf("%s: first deliveries out of order: %v", key, order)
			}
		}
	}
	t.Logf("%d records for %d events (%d duplicates)", len(records), keys*perKey, len(records)-keys*perKey)
}

// Shutdown between the Kafka ack and the mark: the acked rows must still be marked, or the next
// relay would publish them again.
func TestRelayMarksAckedRowsDuringShutdown(t *testing.T) {
	const rows = 5
	ctx := t.Context()
	_, pool := pg.NewDatabase(t, migrations.Payments())
	topic := kf.NewTopic(t, "relay-shutdown", 3)

	for i := range rows {
		if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
			return Write(ctx, tx, Message{Topic: topic, Key: fmt.Sprint("key-", i), Payload: []byte(`{}`), Headers: map[string]string{}})
		}); err != nil {
			t.Fatal(err)
		}
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(kf.Brokers...), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	runCtx, stop := context.WithCancel(ctx)
	r := NewRelay(pool, client,
		RelayConfig{PollInterval: 20 * time.Millisecond, BatchSize: 100, PublishTimeout: 5 * time.Second},
		slog.New(slog.NewTextHandler(io.Discard, nil)), prometheus.NewRegistry())
	r.afterProduce = func(context.Context, pgx.Tx) { stop() }

	done := make(chan error, 1)
	go func() { done <- r.Run(runCtx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v, want context.Canceled", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("relay did not stop")
	}

	var left int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatalf("%d acked rows left unpublished after shutdown", left)
	}
	if got := len(kf.ReadAll(t, topic, rows, 30*time.Second)); got != rows {
		t.Fatalf("got %d records in Kafka, want %d", got, rows)
	}
}

// zombieProducer runs beforeSend once, ahead of the real produce, so a test can cut the relay's
// Postgres connection while its records are still on the way to Kafka.
type zombieProducer struct {
	real       *kgo.Client
	once       sync.Once
	beforeSend func(ctx context.Context)
}

func (z *zombieProducer) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	z.once.Do(func() { z.beforeSend(ctx) })
	return z.real.ProduceSync(ctx, rs...)
}

// The case ADR 0005 accepts: a relay loses its Postgres connection while its produce is in flight,
// another relay publishes the key's events, then the zombie's record lands as a late duplicate.
// First deliveries stay in order and nothing is lost.
func TestZombieRelayDeliversOnlyALateDuplicate(t *testing.T) {
	const key = "key-zombie"
	ctx := t.Context()
	dbURL, pool := pg.NewDatabase(t, migrations.Payments())
	topic := kf.NewTopic(t, "relay-zombie", 3)
	for seq := range 2 {
		payload, _ := json.Marshal(testEvent{Key: key, Seq: seq})
		if err := db.InTx(ctx, pool, func(tx pgx.Tx) error {
			return Write(ctx, tx, Message{Topic: topic, Key: key, Payload: payload, Headers: map[string]string{}})
		}); err != nil {
			t.Fatal(err)
		}
	}

	zombiePool, err := db.Connect(ctx, dbURL+"&application_name=zombie_relay")
	if err != nil {
		t.Fatal(err)
	}
	defer zombiePool.Close()
	client, err := kgo.NewClient(kgo.SeedBrokers(kf.Brokers...), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	runCtx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		stop()
		wg.Wait()
	}()
	newRelay := func(p *pgxpool.Pool, producer Producer) *Relay {
		return NewRelay(p, producer,
			RelayConfig{PollInterval: 20 * time.Millisecond, BatchSize: 10, PublishTimeout: 30 * time.Second},
			slog.New(slog.NewTextHandler(io.Discard, nil)), prometheus.NewRegistry())
	}

	healthy := newRelay(pool, client)
	zombie := newRelay(zombiePool, &zombieProducer{real: client, beforeSend: func(produceCtx context.Context) {
		if _, err := pool.Exec(produceCtx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'zombie_relay'`); err != nil {
			t.Error(err)
			return
		}
		wg.Go(func() { _ = healthy.Run(runCtx) })
		waitPublished(produceCtx, t, pool, 2)
	}})
	wg.Go(func() { _ = zombie.Run(runCtx) })

	var order []int
	for _, rec := range kf.ReadAll(t, topic, 3, 30*time.Second) {
		var e testEvent
		if err := json.Unmarshal(rec.Value, &e); err != nil {
			t.Fatal(err)
		}
		order = append(order, e.Seq)
	}
	if fmt.Sprint(order) != "[0 1 0]" {
		t.Fatalf("partition holds %v, want [0 1 0]: both events in order, then the zombie's late duplicate", order)
	}
}

func waitPublished(ctx context.Context, t *testing.T, pool *pgxpool.Pool, want int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NOT NULL`).Scan(&n); err != nil {
			t.Error(err)
			return
		}
		if n >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("%d of %d rows published", n, want)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}
