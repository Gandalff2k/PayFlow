//go:build integration

package outbox

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/tracing"
	"github.com/Gandalff2k/PayFlow/migrations"
)

// A request writes an event in its transaction; the relay publishes it; a consumer handles it.
// The consumer's span is a child of the request's span, through the outbox row and Kafka, and the
// relay's polling leaves no traces of its own.
func TestTraceCrossesOutboxAndKafka(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	if _, err := tracing.Setup(t.Context(), "test"); err != nil {
		t.Fatal(err)
	}
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	ctx := t.Context()
	_, pool := pg.NewDatabase(t, migrations.Payments())
	topic := kf.NewTopic(t, "trace", 1)

	// The test database's pool was built without the tracer; this one is what services get.
	traced, err := db.Connect(ctx, pool.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	defer traced.Close()

	reqCtx, request := tracing.Tracer().Start(ctx, "POST /v1/payments")
	if err = db.InTx(reqCtx, traced, func(tx pgx.Tx) error {
		return Write(reqCtx, tx, Message{Topic: topic, Key: "k", Payload: []byte(`{}`), Headers: map[string]string{"type": "test"}})
	}); err != nil {
		t.Fatal(err)
	}
	request.End()

	producer, err := kgo.NewClient(kgo.SeedBrokers(kf.Brokers...), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	relay := NewRelay(traced, producer, RelayConfig{PollInterval: 20 * time.Millisecond, BatchSize: 10, PublishTimeout: 5 * time.Second},
		slog.New(slog.DiscardHandler), prometheus.NewRegistry())

	handled := make(chan struct{}, 1)
	consumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: kf.Brokers[0], Group: "g-" + topic, Topics: map[string]string{topic: topic + ".dlq"},
		MaxAttempts: 1, BaseBackoff: 10 * time.Millisecond, HandlerTimeout: 10 * time.Second,
	}, func(ctx context.Context, _ *kgo.Record) (kafka.Outcome, error) {
		_, child := tracing.Tracer().Start(ctx, "post to ledger")
		child.End()
		handled <- struct{}{}
		return kafka.Applied, nil
	}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = relay.Run(runCtx) }()
	go func() { _ = consumer.Run(runCtx) }()
	select {
	case <-handled:
	case <-time.After(60 * time.Second):
		t.Fatal("the event was not consumed")
	}
	time.Sleep(200 * time.Millisecond) // a few more relay polls, which must not be traced
	stop()

	want := request.SpanContext().TraceID()
	var consumed, dbSpans int
	for _, s := range exp.GetSpans() {
		if s.SpanContext.TraceID() != want {
			t.Errorf("span %q in another trace: polls or the relay started a trace of their own", s.Name)
			continue
		}
		switch s.Name {
		case "process " + topic:
			consumed++
			if s.Parent.SpanID() != request.SpanContext().SpanID() {
				t.Errorf("consumer span's parent %s, want the request span %s", s.Parent.SpanID(), request.SpanContext().SpanID())
			}
		case "pg INSERT", "pg batch", "pg BEGIN", "pg COMMIT", "pg pool acquire":
			dbSpans++
		}
	}
	if consumed != 1 {
		t.Errorf("%d consumer spans, want 1", consumed)
	}
	if dbSpans == 0 {
		t.Error("no Postgres spans under the request")
	}
}
