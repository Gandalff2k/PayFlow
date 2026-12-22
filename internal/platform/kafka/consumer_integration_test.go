//go:build integration

package kafka_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/testinfra"
)

var kf *testinfra.Kafka

func TestMain(m *testing.M) {
	var err error
	if kf, err = testinfra.StartKafka(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	kf.Stop()
	os.Exit(code)
}

func TestStuckPartitionDoesNotStallOthers(t *testing.T) {
	topic := kf.NewTopic(t, "stuck-partition", 2)
	producer, err := kafka.NewProducer(kf.Brokers[0], kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	produce := func(partition int32, n int) {
		t.Helper()
		for i := range n {
			rec := &kgo.Record{Topic: topic, Partition: partition, Value: []byte(strconv.Itoa(i))}
			if perr := producer.ProduceSync(t.Context(), rec).FirstErr(); perr != nil {
				t.Fatal(perr)
			}
		}
	}

	release := make(chan struct{})
	stuckEntered := make(chan struct{}, 1)
	var handled [2]atomic.Int64
	handler := func(ctx context.Context, rec *kgo.Record) (kafka.Outcome, error) {
		if rec.Partition == 0 {
			select {
			case stuckEntered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		handled[rec.Partition].Add(1)
		return kafka.Applied, nil
	}

	c, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: kf.Brokers[0], Group: "g-" + topic, Topics: map[string]string{topic: topic + ".dlq"},
		MaxAttempts: 1, BaseBackoff: 10 * time.Millisecond, HandlerTimeout: time.Minute,
	}, handler, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _ = c.Run(ctx) })
	defer func() {
		cancel()
		wg.Wait()
	}()

	produce(0, 1)
	select {
	case <-stuckEntered:
	case <-time.After(30 * time.Second):
		t.Fatal("partition 0 never reached the handler")
	}
	// Separate fetches for partition 0 while its worker is stuck: with a blocking hand-off the
	// poll loop would wait on that worker and partition 1 would starve.
	for range 3 {
		produce(0, 1)
		time.Sleep(300 * time.Millisecond)
	}

	const others = 20
	produce(1, others)
	waitFor(t, "partition 1 while partition 0 is stuck", func() bool { return handled[1].Load() == others })
	if got := handled[0].Load(); got != 0 {
		t.Fatalf("partition 0 handled %d records while stuck", got)
	}

	close(release)
	waitFor(t, "partition 0 after release", func() bool { return handled[0].Load() == 4 })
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
