//go:build integration

package kafka_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
)

func TestRetriedAndDeadLetteredRecordsShowInTheirSpans(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	topic, dlq := kf.NewTopic(t, "trace-retries", 1), kf.NewTopic(t, "trace-retries-dlq", 1)
	producer, err := kafka.NewProducer(kf.Brokers[0])
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	for _, value := range []string{"retried", "poison"} {
		if err = producer.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Value: []byte(value)}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	var retried atomic.Int32
	consumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: kf.Brokers[0], Group: "g-" + topic, Topics: map[string]string{topic: dlq},
		MaxAttempts: 2, BaseBackoff: 10 * time.Millisecond, HandlerTimeout: 10 * time.Second,
	}, func(_ context.Context, rec *kgo.Record) (kafka.Outcome, error) {
		if string(rec.Value) == "retried" && retried.Add(1) == 2 {
			return kafka.Applied, nil
		}
		return "", errors.New("boom")
	}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _ = consumer.Run(ctx) })
	defer func() {
		cancel()
		wg.Wait()
	}()

	waitFor(t, "both records' spans", func() bool { return len(exp.GetSpans()) == 2 })
	for i, want := range []struct {
		status       codes.Code
		failures     int
		deadLettered bool
	}{{codes.Unset, 1, false}, {codes.Error, 2, true}} {
		s := exp.GetSpans()[i]
		attrs := map[string]string{}
		for _, a := range s.Attributes {
			attrs[string(a.Key)] = a.Value.String()
		}
		if s.Name != "process "+topic || s.Status.Code != want.status || len(s.Events) != want.failures ||
			attrs["payflow.attempts"] != "2" || (attrs["payflow.dead_lettered"] == "true") != want.deadLettered {
			t.Errorf("record %d: %q status %v, %d events, %v", i, s.Name, s.Status.Code, len(s.Events), attrs)
		}
	}
}
