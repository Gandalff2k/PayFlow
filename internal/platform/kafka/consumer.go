package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
	"github.com/Gandalff2k/PayFlow/internal/platform/tracing"
)

// ErrPermanent marks a record that no retry can fix (bad payload, unsupported schema): it goes to
// the DLQ at once.
var ErrPermanent = errors.New("permanent failure")

func Permanent(err error) error { return fmt.Errorf("%w: %w", ErrPermanent, err) }

type Outcome string

const (
	Applied   Outcome = "applied"
	Duplicate Outcome = "duplicate"
	Ignored   Outcome = "ignored"
)

type Handler func(ctx context.Context, rec *kgo.Record) (Outcome, error)

// AttemptsToOutlast is the MaxAttempts whose backoff (base, 2×base, 4×base, …) between attempts
// adds up to more than d, for handlers that wait on something that clears after d.
func AttemptsToOutlast(d, base time.Duration) int {
	attempts, waited := 1, time.Duration(0)
	for waited <= d {
		waited += base << (attempts - 1)
		attempts++
	}
	return attempts
}

type ConsumerConfig struct {
	Brokers string
	Group   string
	// Topics maps each consumed topic to its dead-letter topic.
	Topics         map[string]string
	MaxAttempts    int
	BaseBackoff    time.Duration
	HandlerTimeout time.Duration
}

type topicPartition struct {
	topic     string
	partition int32
}

// Consumer processes each assigned partition in its own goroutine: partitions in parallel,
// records of one partition strictly in order. Offsets are committed only after the handler
// returned, so a crash replays records and the handler's inbox removes the duplicates.
type Consumer struct {
	cfg     ConsumerConfig
	handle  Handler
	log     *slog.Logger
	client  *kgo.Client
	records *prometheus.CounterVec
	lag     *prometheus.HistogramVec

	mu    sync.Mutex
	parts map[topicPartition]*partitionWorker
}

func NewConsumer(cfg ConsumerConfig, handle Handler, log *slog.Logger, reg prometheus.Registerer) (*Consumer, error) {
	c := &Consumer{
		cfg: cfg, handle: handle, log: log,
		records: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "consumer_records_total", Help: "Consumed records by consumer and result.",
		}, []string{"consumer", "result"}),
		parts: map[topicPartition]*partitionWorker{},
	}
	// A service may run several consumers (payments: renewals and disputes); they share the
	// metrics, told apart by the consumer label.
	var err error
	if c.records, err = registerShared(reg, c.records); err != nil {
		return nil, err
	}
	lag := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "consumer_lag_seconds",
		Help:    "From the record's append to Kafka to its handler returning, per consumer.",
		Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60},
	}, []string{"consumer"})
	if c.lag, err = registerShared(reg, lag); err != nil {
		return nil, err
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(cfg.Brokers, ",")...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(slices.Collect(maps.Keys(cfg.Topics))...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(c.assigned),
		kgo.OnPartitionsRevoked(c.revoked),
		kgo.OnPartitionsLost(c.revoked),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka consumer: %w", err)
	}
	c.client = cl
	return c, nil
}

func registerShared[T prometheus.Collector](reg prometheus.Registerer, col T) (T, error) {
	err := reg.Register(col)
	if err == nil {
		return col, nil
	}
	var already prometheus.AlreadyRegisteredError
	if !errors.As(err, &already) {
		return col, fmt.Errorf("register consumer metrics: %w", err)
	}
	existing, ok := already.ExistingCollector.(T)
	if !ok {
		return col, fmt.Errorf("register consumer metrics: %w", err)
	}
	return existing, nil
}

func (c *Consumer) Run(ctx context.Context) error {
	defer c.client.Close()
	for {
		fetches := c.client.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			break
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.Canceled) {
				c.log.WarnContext(ctx, "fetch failed", slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
			}
		})
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 {
				return
			}
			c.mu.Lock()
			w := c.parts[topicPartition{p.Topic, p.Partition}]
			c.mu.Unlock()
			if w != nil {
				w.enqueue(p.Records)
			}
		})
		c.client.AllowRebalance()
	}
	c.stopAll()
	// The last poll blocked rebalancing; leaving the group on Close waits for it forever otherwise.
	c.client.AllowRebalance()
	return ctx.Err()
}

func (c *Consumer) assigned(ctx context.Context, _ *kgo.Client, assigned map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, partitions := range assigned {
		for _, p := range partitions {
			w := &partitionWorker{
				c: c, topic: topic, partition: p,
				wake: make(chan struct{}, 1),
				quit: make(chan struct{}),
				done: make(chan struct{}),
			}
			c.parts[topicPartition{topic, p}] = w
			go w.run(context.WithoutCancel(ctx))
		}
	}
}

// revoked waits for each worker to finish the record in hand and commit, so the next owner of the
// partition starts right after it.
func (c *Consumer) revoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	c.mu.Lock()
	var stopping []*partitionWorker
	for topic, partitions := range revoked {
		for _, p := range partitions {
			if w, ok := c.parts[topicPartition{topic, p}]; ok {
				delete(c.parts, topicPartition{topic, p})
				stopping = append(stopping, w)
			}
		}
	}
	c.mu.Unlock()
	for _, w := range stopping {
		w.stop()
	}
}

func (c *Consumer) stopAll() {
	c.mu.Lock()
	all := make([]*partitionWorker, 0, len(c.parts))
	for k, w := range c.parts {
		all = append(all, w)
		delete(c.parts, k)
	}
	c.mu.Unlock()
	for _, w := range all {
		w.stop()
	}
}

// partitionWorker owns one partition. The poll loop hands it batches through enqueue, which never
// blocks: a slow or stuck partition must not stall the others or keep the group from rebalancing.
// While a batch waits untaken, the partition's fetching is paused, so the backlog stays bounded.
type partitionWorker struct {
	c         *Consumer
	topic     string
	partition int32
	wake      chan struct{}
	quit      chan struct{}
	done      chan struct{}

	mu      sync.Mutex
	queue   [][]*kgo.Record
	paused  bool
	stopped bool
}

func (w *partitionWorker) enqueue(batch []*kgo.Record) {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	w.queue = append(w.queue, batch)
	if len(w.queue) > 1 && !w.paused {
		w.c.client.PauseFetchPartitions(w.topicPartitions())
		w.paused = true
	}
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// next returns false once the worker is told to stop; batches still queued are dropped and, being
// uncommitted, redelivered to the partition's next owner.
func (w *partitionWorker) next() ([]*kgo.Record, bool) {
	for {
		if w.stopping() {
			return nil, false
		}
		w.mu.Lock()
		if len(w.queue) > 0 {
			batch := w.queue[0]
			w.queue[0] = nil
			w.queue = w.queue[1:]
			if len(w.queue) == 0 && w.paused {
				w.c.client.ResumeFetchPartitions(w.topicPartitions())
				w.paused = false
			}
			w.mu.Unlock()
			return batch, true
		}
		w.mu.Unlock()
		select {
		case <-w.quit:
			return nil, false
		case <-w.wake:
		}
	}
}

// exit resumes the partition: the client keeps pauses across rebalances, and a partition left
// paused would never be fetched again if it came back to this consumer.
func (w *partitionWorker) exit() {
	w.mu.Lock()
	w.stopped = true
	w.queue = nil
	if w.paused {
		w.c.client.ResumeFetchPartitions(w.topicPartitions())
		w.paused = false
	}
	w.mu.Unlock()
	close(w.done)
}

func (w *partitionWorker) stopping() bool {
	select {
	case <-w.quit:
		return true
	default:
		return false
	}
}

func (w *partitionWorker) topicPartitions() map[string][]int32 {
	return map[string][]int32{w.topic: {w.partition}}
}

func (w *partitionWorker) stop() {
	close(w.quit)
	<-w.done
}

func (w *partitionWorker) run(ctx context.Context) {
	defer w.exit()
	for {
		batch, ok := w.next()
		if !ok {
			return
		}
		var last *kgo.Record
		// A revoked worker settles the record in hand, not the rest of the batch: the new owner
		// is waiting for the commit.
		for _, rec := range batch {
			if w.stopping() || !w.process(logging.WithCorrelationID(ctx, header(rec, contractsCorrelationHeader)), rec) {
				break
			}
			last = rec
		}
		if last != nil {
			commitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			if err := w.c.client.CommitRecords(commitCtx, last); err != nil {
				w.c.log.WarnContext(ctx, "offset commit failed; records will be redelivered",
					slog.String("topic", w.topic), slog.Int("partition", int(w.partition)), slog.Any("error", err))
			}
			cancel()
		}
	}
}

// process returns false when the worker was told to stop before the record was settled.
func (w *partitionWorker) process(ctx context.Context, rec *kgo.Record) bool {
	cfg := w.c.cfg
	// A child of the span that wrote the event (its traceparent header), so the event's effects
	// show in the trace of the request that caused it. One span covers every attempt.
	ctx, span := tracing.Tracer().Start(tracing.Extract(ctx, func(k string) string { return header(rec, k) }),
		"process "+rec.Topic, trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", rec.Topic),
			attribute.String("messaging.consumer.group.name", cfg.Group),
			attribute.Int("messaging.destination.partition.id", int(rec.Partition)),
			attribute.Int64("messaging.kafka.offset", rec.Offset),
		))
	defer span.End()
	for attempt := 1; ; attempt++ {
		hctx, cancel := context.WithTimeout(ctx, cfg.HandlerTimeout)
		outcome, err := w.c.handle(hctx, rec)
		cancel()
		if err == nil {
			span.SetAttributes(attribute.String("payflow.outcome", string(outcome)), attribute.Int("payflow.attempts", attempt))
			w.c.records.WithLabelValues(cfg.Group, string(outcome)).Inc()
			w.c.lag.WithLabelValues(cfg.Group).Observe(time.Since(rec.Timestamp).Seconds())
			return true
		}
		span.AddEvent("attempt failed", trace.WithAttributes(attribute.Int("attempt", attempt), attribute.String("error", err.Error())))
		if errors.Is(err, ErrPermanent) || attempt >= cfg.MaxAttempts {
			span.SetAttributes(attribute.Bool("payflow.dead_lettered", true), attribute.Int("payflow.attempts", attempt))
			span.SetStatus(codes.Error, err.Error())
			return w.deadLetter(ctx, rec, err, attempt)
		}
		backoff := cfg.BaseBackoff << (attempt - 1)
		w.c.log.WarnContext(ctx, "handler failed, retrying", slog.String("topic", rec.Topic),
			slog.Int("partition", int(rec.Partition)), slog.Int64("offset", rec.Offset),
			slog.Int("attempt", attempt), slog.Any("error", err))
		if !w.sleep(backoff) {
			return false
		}
	}
}

func (w *partitionWorker) deadLetter(ctx context.Context, rec *kgo.Record, cause error, attempts int) bool {
	dlq := &kgo.Record{
		Topic: w.c.cfg.Topics[rec.Topic], Key: rec.Key, Value: rec.Value,
		Headers: append(append([]kgo.RecordHeader{}, rec.Headers...),
			kgo.RecordHeader{Key: "error", Value: []byte(cause.Error())},
			kgo.RecordHeader{Key: "attempts", Value: []byte(strconv.Itoa(attempts))},
			kgo.RecordHeader{Key: "source_partition", Value: []byte(strconv.Itoa(int(rec.Partition)))},
			kgo.RecordHeader{Key: "source_offset", Value: []byte(strconv.FormatInt(rec.Offset, 10))},
		),
	}
	for try := 0; ; try++ {
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := w.c.client.ProduceSync(pctx, dlq).FirstErr()
		cancel()
		if err == nil {
			w.c.records.WithLabelValues(w.c.cfg.Group, "dlq").Inc()
			w.c.log.ErrorContext(ctx, "record sent to DLQ", slog.String("dlq", w.c.cfg.Topics[rec.Topic]),
				slog.Int("partition", int(rec.Partition)), slog.Int64("offset", rec.Offset), slog.Any("error", cause))
			return true
		}
		w.c.log.ErrorContext(ctx, "DLQ produce failed", slog.Any("error", err))
		if !w.sleep(min(w.c.cfg.BaseBackoff<<min(try, 5), 5*time.Second)) {
			return false
		}
	}
}

// The header name matches internal/contracts; platform code does not import contracts.
const contractsCorrelationHeader = "correlation_id"

func header(rec *kgo.Record, key string) string {
	for _, h := range rec.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (w *partitionWorker) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-w.quit:
		return false
	case <-t.C:
		return true
	}
}
