//go:build integration

// Package testinfra starts one Postgres and one Kafka container per test package and hands each
// test its own database or topic, so tests in a package stay isolated without a container each.
package testinfra

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/platform/db"
)

type Postgres struct {
	container *tcpostgres.PostgresContainer
	adminURL  string
}

func StartPostgres(ctx context.Context) (*Postgres, error) {
	c, err := tcpostgres.Run(ctx, "postgres:17.6",
		tcpostgres.WithDatabase("payflow"),
		tcpostgres.WithUsername("payflow"),
		tcpostgres.WithPassword("payflow"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, fmt.Errorf("start postgres: %w", err)
	}
	u, err := c.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return nil, fmt.Errorf("postgres url: %w", err)
	}
	return &Postgres{container: c, adminURL: u}, nil
}

func (p *Postgres) Stop() { _ = testcontainers.TerminateContainer(p.container) }

var dbSeq atomic.Int64

// NewDatabase creates a fresh database, applies migrations and returns its URL and a pool.
func (p *Postgres) NewDatabase(t testing.TB, migrations fs.FS) (string, *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	name := fmt.Sprintf("t_%d_%d", time.Now().UnixNano(), dbSeq.Add(1))
	admin, err := db.Connect(ctx, p.adminURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err = admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(p.adminURL)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	if err = db.Migrate(ctx, u.String(), migrations, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	pool, err := db.Connect(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return u.String(), pool
}

type Kafka struct {
	container *tckafka.KafkaContainer
	Brokers   []string
}

func StartKafka(ctx context.Context) (*Kafka, error) {
	c, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.5.0", tckafka.WithClusterID("payflow-test"))
	if err != nil {
		return nil, fmt.Errorf("start kafka: %w", err)
	}
	brokers, err := c.Brokers(ctx)
	if err != nil {
		return nil, fmt.Errorf("kafka brokers: %w", err)
	}
	return &Kafka{container: c, Brokers: brokers}, nil
}

func (k *Kafka) Stop() { _ = testcontainers.TerminateContainer(k.container) }

var topicSeq atomic.Int64

// NewTopic creates a uniquely named topic and returns its name.
func (k *Kafka) NewTopic(t testing.TB, prefix string, partitions int32) string {
	t.Helper()
	name := fmt.Sprintf("%s.%d.%d", strings.ReplaceAll(prefix, "/", "."), time.Now().UnixNano(), topicSeq.Add(1))
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	resp, err := kadm.NewClient(cl).CreateTopic(t.Context(), partitions, 1, nil, name)
	if err == nil {
		err = resp.Err
	}
	if err != nil {
		t.Fatalf("create topic %s: %v", name, err)
	}
	return name
}

// ReadAll consumes topic from the start until at least want records arrived, then on to the end
// offsets of that moment: duplicates count towards want and must not cut the read short.
func (k *Kafka) ReadAll(t testing.TB, topic string, want int, timeout time.Duration) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	var (
		out  []*kgo.Record
		next = map[int32]int64{}
		end  map[int32]int64
	)
	caughtUp := func() bool {
		for p, e := range end {
			if next[p] < e {
				return false
			}
		}
		return true
	}
	for {
		if end == nil && len(out) >= want {
			offsets, err := kadm.NewClient(cl).ListEndOffsets(ctx, topic)
			if err == nil {
				err = offsets.Error()
			}
			if err != nil {
				t.Fatalf("end offsets of %s: %v", topic, err)
			}
			end = map[int32]int64{}
			offsets.Each(func(o kadm.ListedOffset) { end[o.Partition] = o.Offset })
		}
		if end != nil && caughtUp() {
			return out
		}
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return out
		}
		fetches.EachRecord(func(r *kgo.Record) {
			out = append(out, r)
			next[r.Partition] = r.Offset + 1
		})
	}
}

type Redis struct {
	container testcontainers.Container
	URL       string
}

func StartRedis(ctx context.Context) (*Redis, error) {
	c, err := testcontainers.Run(ctx, "redis:7.4.5",
		testcontainers.WithExposedPorts("6379/tcp"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp")),
	)
	if err != nil {
		return nil, fmt.Errorf("start redis: %w", err)
	}
	endpoint, err := c.PortEndpoint(ctx, "6379/tcp", "redis")
	if err != nil {
		return nil, fmt.Errorf("redis endpoint: %w", err)
	}
	return &Redis{container: c, URL: endpoint}, nil
}

func (r *Redis) Stop() { _ = testcontainers.TerminateContainer(r.container) }
