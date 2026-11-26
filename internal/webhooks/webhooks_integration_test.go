//go:build integration

package webhooks_test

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
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/merchantsim"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/testinfra"
	"github.com/Gandalff2k/PayFlow/internal/webhooks"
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

type env struct {
	t      *testing.T
	store  webhooks.Store
	fanout webhooks.Fanout
	sim    string
}

func setup(t *testing.T, dispatchers int) env {
	t.Helper()
	_, pool := pg.NewDatabase(t, migrations.Webhooks())
	mux := http.NewServeMux()
	merchantsim.New().Routes(mux)
	sim := httptest.NewServer(mux)
	t.Cleanup(sim.Close)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for range dispatchers {
		d := webhooks.NewDispatcher(pool, webhooks.DispatcherConfig{
			PollInterval: 20 * time.Millisecond, BatchSize: 10, Lease: 5 * time.Second, Timeout: 2 * time.Second,
			Retries: []time.Duration{50 * time.Millisecond, 50 * time.Millisecond, 50 * time.Millisecond},
		}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
		wg.Go(func() { _ = d.Run(ctx) })
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	return env{t: t, store: webhooks.Store{Pool: pool}, fanout: webhooks.Fanout{Pool: pool}, sim: sim.URL}
}

func (e env) endpoint(merchant, name string) {
	e.t.Helper()
	ep, err := e.store.CreateEndpoint(e.t.Context(), merchant, e.sim+"/webhooks/"+name)
	if err != nil {
		e.t.Fatal(err)
	}
	e.put("/v1/endpoints/"+name+"/secret", map[string]string{"secret": ep.Secret}, http.MethodPut)
}

func (e env) put(path string, body any, method string) {
	e.t.Helper()
	b, _ := json.Marshal(body)
	req, _ := http.NewRequestWithContext(e.t.Context(), method, e.sim+path, bytes.NewReader(b))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	_ = resp.Body.Close()
}

func (e env) event(merchant, typ string) []byte {
	data, _ := json.Marshal(map[string]any{"subscription_id": uuid.New(), "merchant_id": merchant, "status": "active"})
	v, _ := json.Marshal(contracts.Envelope{EventID: uuid.New(), Type: typ, SchemaVersion: 1, OccurredAt: time.Now().UTC(), Data: data})
	return v
}

func (e env) handle(value []byte) kafka.Outcome {
	e.t.Helper()
	out, err := e.fanout.Handle(e.t.Context(), &kgo.Record{Value: value})
	if err != nil {
		e.t.Fatal(err)
	}
	return out
}

func (e env) received(endpoint string) []merchantsim.Received {
	e.t.Helper()
	req, _ := http.NewRequestWithContext(e.t.Context(), http.MethodGet, e.sim+"/v1/received?endpoint="+endpoint, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var body struct{ Received []merchantsim.Received }
	_ = json.NewDecoder(resp.Body).Decode(&body)
	return body.Received
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestFailedDeliveriesAreRetriedAndSigned(t *testing.T) {
	e := setup(t, 1)
	e.endpoint("m_w", "shop")
	e.put("/v1/test/failures", map[string]int{"next": 2}, http.MethodPost)

	ev := e.event("m_w", contracts.TypeSubscriptionRenewed)
	if out := e.handle(ev); out != kafka.Applied {
		t.Fatalf("fan out: %s", out)
	}
	if out := e.handle(ev); out != kafka.Duplicate {
		t.Fatalf("redelivered event: %s", out)
	}
	if out := e.handle(e.event("m_w", contracts.TypeRenewalDue)); out != kafka.Ignored {
		t.Fatalf("internal event must not reach merchants: %s", out)
	}

	waitFor(t, "third attempt", func() bool { return len(e.received("shop")) == 3 })
	got := e.received("shop")
	for i, r := range got {
		if !r.SignatureValid {
			t.Fatalf("attempt %d signature: %s", i+1, r.SignatureError)
		}
	}
	if got[0].AnsweredStatus != 500 || got[2].AnsweredStatus != 200 {
		t.Fatalf("answers %d, %d", got[0].AnsweredStatus, got[2].AnsweredStatus)
	}
	waitFor(t, "delivered status", func() bool {
		ds, _ := e.store.ListDeliveries(t.Context(), "m_w", 10)
		return len(ds) == 1 && ds[0].Status == "delivered" && len(ds[0].Attempts) == 3
	})
}

func TestDeliveryFailsAfterLastRetry(t *testing.T) {
	e := setup(t, 1)
	e.endpoint("m_f", "down")
	e.put("/v1/test/failures", map[string]int{"next": 100}, http.MethodPost)
	e.handle(e.event("m_f", contracts.TypeSubscriptionCanceled))
	waitFor(t, "failed status", func() bool {
		ds, _ := e.store.ListDeliveries(t.Context(), "m_f", 10)
		return len(ds) == 1 && ds[0].Status == "failed" && len(ds[0].Attempts) == 4
	})
}

func TestTwoDispatchersSendEachDeliveryOnce(t *testing.T) {
	e := setup(t, 2)
	e.endpoint("m_x", "a")
	e.endpoint("m_x", "b")
	const events = 40
	for range events {
		e.handle(e.event("m_x", contracts.TypeSubscriptionActivated))
	}
	waitFor(t, "all deliveries", func() bool { return len(e.received("a")) >= events && len(e.received("b")) >= events })
	time.Sleep(200 * time.Millisecond)
	for _, ep := range []string{"a", "b"} {
		seen := map[string]int{}
		for _, r := range e.received(ep) {
			seen[r.EventID]++
		}
		if len(seen) != events {
			t.Fatalf("%s got %d distinct events", ep, len(seen))
		}
		for id, n := range seen {
			if n != 1 {
				t.Fatalf("%s got event %s %d times", ep, id, n)
			}
		}
	}
}
