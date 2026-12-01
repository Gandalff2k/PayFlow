package kafka

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestAttemptsToOutlast(t *testing.T) {
	base := 500 * time.Millisecond
	for _, lease := range []time.Duration{0, time.Second, 15 * time.Second, time.Minute} {
		n := AttemptsToOutlast(lease, base)
		var waited, before time.Duration
		for attempt := 1; attempt < n; attempt++ {
			before = waited
			waited += base << (attempt - 1)
		}
		if waited <= lease || (n > 2 && before > lease) {
			t.Errorf("lease %s: %d attempts wait %s (one fewer waits %s)", lease, n, waited, before)
		}
	}
	if n := AttemptsToOutlast(15*time.Second, base); n != 6 {
		t.Errorf("15s lease with 500ms base: %d attempts, want 6 (0.5+1+2+4+8 = 15.5s)", n)
	}
}

func TestTwoConsumersInOneProcessShareTheirMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	handle := func(context.Context, *kgo.Record) (Outcome, error) { return Applied, nil }
	var consumers []*Consumer
	for _, group := range []string{"a", "b"} {
		c, err := NewConsumer(ConsumerConfig{Brokers: "localhost:1", Group: group, Topics: map[string]string{"t": "t.dlq"}},
			handle, slog.New(slog.DiscardHandler), reg)
		if err != nil {
			t.Fatalf("consumer %s: %v", group, err)
		}
		t.Cleanup(c.client.Close)
		consumers = append(consumers, c)
	}
	if consumers[0].records != consumers[1].records {
		t.Fatal("second consumer got its own, unregistered counter")
	}
}
