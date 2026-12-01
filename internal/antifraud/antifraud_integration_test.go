//go:build integration

package antifraud_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Gandalff2k/PayFlow/internal/antifraud"
	"github.com/Gandalff2k/PayFlow/internal/contracts"
	antifraudv1 "github.com/Gandalff2k/PayFlow/internal/gen/antifraud/v1"
	"github.com/Gandalff2k/PayFlow/internal/platform/grpcx"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/testinfra"
	"github.com/Gandalff2k/PayFlow/migrations"
)

var (
	pg *testinfra.Postgres
	rd *testinfra.Redis
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	if pg, err = testinfra.StartPostgres(ctx); err == nil {
		rd, err = testinfra.StartRedis(ctx)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	rd.Stop()
	pg.Stop()
	os.Exit(code)
}

type fixture struct {
	client antifraudv1.AntifraudServiceClient
	store  *antifraud.Store
}

// start runs antifraud over a real gRPC server on a free port.
func start(t *testing.T, limits antifraud.Limits) fixture {
	t.Helper()
	_, pool := pg.NewDatabase(t, migrations.Antifraud())
	opts, err := redis.ParseURL(rd.URL)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { _ = rdb.Close() })
	store := antifraud.NewStore(pool)
	svc := antifraud.NewService(store, antifraud.NewVelocity(rdb, limits.Window), limits, prometheus.NewRegistry())
	srv := grpcx.NewServer(slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	antifraudv1.RegisterAntifraudServiceServer(srv, antifraud.NewGRPCServer(svc, slog.New(slog.DiscardHandler)))

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- grpcx.Serve(ctx, srv, addr) }()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return fixture{client: antifraudv1.NewAntifraudServiceClient(conn), store: store}
}

var defaultLimits = antifraud.Limits{Window: 10 * time.Minute, DeviceCards: 3, IPCards: 5}

func (f fixture) check(t *testing.T, paymentID uuid.UUID, card string, customer *antifraudv1.Customer) *antifraudv1.CheckResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	resp, err := f.client.Check(ctx, &antifraudv1.CheckRequest{
		PaymentId: paymentID.String(), MerchantId: "m_test", CardToken: card, Customer: customer,
		Amount:    &antifraudv1.Money{Minor: 1000, Currency: "USD"},
		Initiator: antifraudv1.Initiator_INITIATOR_CUSTOMER,
	})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func declined(r *antifraudv1.CheckResponse, rule string) bool {
	return r.GetDecision() == antifraudv1.Decision_DECISION_DECLINE && slices.Contains(r.GetRules(), rule)
}

func TestDeviceAndIPVelocity(t *testing.T) {
	f := start(t, defaultLimits)
	device := &antifraudv1.Customer{DeviceId: "dev_" + uuid.NewString(), Ip: "10.0.0.1"}
	for i := range 3 {
		if r := f.check(t, uuid.New(), fmt.Sprint("tok_card_", i), device); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
			t.Fatalf("card %d: %v", i+1, r)
		}
	}
	if r := f.check(t, uuid.New(), "tok_card_0", device); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("a card seen before is not a new card: %v", r)
	}
	if r := f.check(t, uuid.New(), "tok_card_3", device); !declined(r, antifraud.RuleDeviceCardVelocity) {
		t.Fatalf("4th card on a device: %v", r)
	}

	ip := "10.0.0." + fmt.Sprint(time.Now().UnixNano()%200+2)
	for i := range 5 {
		r := f.check(t, uuid.New(), fmt.Sprint("tok_ip_", i), &antifraudv1.Customer{Ip: ip, DeviceId: uuid.NewString()})
		if r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
			t.Fatalf("ip card %d: %v", i+1, r)
		}
	}
	if r := f.check(t, uuid.New(), "tok_ip_5", &antifraudv1.Customer{Ip: ip, DeviceId: uuid.NewString()}); !declined(r, antifraud.RuleIPCardVelocity) {
		t.Fatalf("6th card on an ip: %v", r)
	}
}

func TestOldCardsLeaveTheWindow(t *testing.T) {
	f := start(t, antifraud.Limits{Window: 300 * time.Millisecond, DeviceCards: 1, IPCards: 100})
	device := &antifraudv1.Customer{DeviceId: "dev_" + uuid.NewString()}
	f.check(t, uuid.New(), "tok_a", device)
	if r := f.check(t, uuid.New(), "tok_b", device); !declined(r, antifraud.RuleDeviceCardVelocity) {
		t.Fatalf("second card inside the window: %v", r)
	}
	time.Sleep(400 * time.Millisecond)
	if r := f.check(t, uuid.New(), "tok_c", device); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("after the window: %v", r)
	}
}

func TestBlocklist(t *testing.T) {
	f := start(t, defaultLimits)
	if err := f.store.Block(t.Context(), antifraud.BlocklistEntry{Kind: "email", Value: "bad@example.com", Reason: "test"}); err != nil {
		t.Fatal(err)
	}
	if r := f.check(t, uuid.New(), "tok_x", &antifraudv1.Customer{Email: "bad@example.com"}); !declined(r, antifraud.RuleBlocklist) {
		t.Fatalf("blocklisted email: %v", r)
	}
	if r := f.check(t, uuid.New(), "tok_x", &antifraudv1.Customer{Email: "good@example.com"}); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("clean email: %v", r)
	}
}

func TestRepeatedCheckReturnsTheFirstDecisionWithoutCounting(t *testing.T) {
	f := start(t, antifraud.Limits{Window: time.Minute, DeviceCards: 1, IPCards: 100})
	device := &antifraudv1.Customer{DeviceId: "dev_" + uuid.NewString()}
	first := uuid.New()
	f.check(t, first, "tok_a", device)
	second := uuid.New()
	if r := f.check(t, second, "tok_b", device); !declined(r, antifraud.RuleDeviceCardVelocity) {
		t.Fatalf("second card: %v", r)
	}
	// The first payment asked again (a takeover): same answer, approve, though its device is now
	// over the limit, and nothing counted.
	if r := f.check(t, first, "tok_a", device); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("repeat of the first: %v", r)
	}
	got, found, err := f.store.Decision(t.Context(), second)
	if err != nil || !found || got.DeviceCards != 2 {
		t.Fatalf("stored decision: %+v %v %v", got, found, err)
	}
	if list, err := f.store.ListDecisions(t.Context(), "m_test", 10); err != nil || len(list) != 2 {
		t.Fatalf("decisions: %d %v", len(list), err)
	}
}

func (f fixture) checkCard(t *testing.T, token, fingerprint string, customer *antifraudv1.Customer) *antifraudv1.CheckResponse {
	t.Helper()
	resp, err := f.client.Check(t.Context(), &antifraudv1.CheckRequest{
		PaymentId: uuid.NewString(), MerchantId: "m_test", CardToken: token, CardFingerprint: fingerprint,
		Customer: customer, Amount: &antifraudv1.Money{Minor: 1000, Currency: "USD"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestOneCardTokenizedTwiceIsOneCard(t *testing.T) {
	f := start(t, antifraud.Limits{Window: time.Minute, DeviceCards: 1, IPCards: 100})
	device := &antifraudv1.Customer{DeviceId: "dev_" + uuid.NewString()}
	f.checkCard(t, "card_first", "fp_same", device)
	if r := f.checkCard(t, "card_second", "fp_same", device); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("second token of the same card counted as a new card: %v", r)
	}
	if r := f.checkCard(t, "card_third", "fp_other", device); !declined(r, antifraud.RuleDeviceCardVelocity) {
		t.Fatalf("a different card: %v", r)
	}
	if err := f.store.Block(t.Context(), antifraud.BlocklistEntry{Kind: "card", Value: "fp_blocked"}); err != nil {
		t.Fatal(err)
	}
	if r := f.checkCard(t, "card_fresh_token", "fp_blocked", &antifraudv1.Customer{DeviceId: uuid.NewString()}); !declined(r, antifraud.RuleBlocklist) {
		t.Fatalf("a blocked card under a new token: %v", r)
	}
}

func TestInvalidRequest(t *testing.T) {
	f := start(t, defaultLimits)
	_, err := f.client.Check(t.Context(), &antifraudv1.CheckRequest{PaymentId: "nope"})
	if err == nil {
		t.Fatal("invalid payment id accepted")
	}
}

func lostRecord(t *testing.T, eventID, paymentID uuid.UUID, fraud bool) *kgo.Record {
	t.Helper()
	data, _ := json.Marshal(contracts.DisputeLost{
		DisputeID: uuid.New(), PaymentID: paymentID, MerchantID: "m_test", Amount: money.New(1000, money.USD),
		Fee: money.New(1500, money.USD), Fraud: fraud, Resolution: contracts.ResolutionDeadline,
	})
	b, _ := json.Marshal(contracts.Envelope{EventID: eventID, Type: contracts.TypeDisputeLost, SchemaVersion: 1, AggregateID: uuid.New(), Data: data})
	return &kgo.Record{Value: b}
}

func TestLostFraudDisputeBlocksCardAndDevice(t *testing.T) {
	f := start(t, defaultLimits)
	learner := antifraud.NewDisputeLearner(f.store, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	device := "dev_" + uuid.NewString()
	paid := uuid.New()
	if r := f.check(t, paid, "tok_stolen", &antifraudv1.Customer{DeviceId: device, Ip: "10.9.9.9", Email: "x@example.com"}); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("first payment: %v", r)
	}

	event := uuid.New()
	for i, want := range []kafka.Outcome{kafka.Applied, kafka.Duplicate} {
		got, err := learner.Handle(t.Context(), lostRecord(t, event, paid, true))
		if err != nil || got != want {
			t.Fatalf("delivery %d: %s %v, want %s", i+1, got, err, want)
		}
	}
	if got, err := learner.Handle(t.Context(), lostRecord(t, uuid.New(), paid, false)); err != nil || got != kafka.Ignored {
		t.Fatalf("non-fraud dispute: %s %v", got, err)
	}
	if got, err := learner.Handle(t.Context(), lostRecord(t, uuid.New(), uuid.New(), true)); err != nil || got != kafka.Applied {
		t.Fatalf("payment without a decision: %s %v", got, err)
	}

	list, err := f.store.Blocklist(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]string{}
	for _, e := range list {
		kinds[e.Kind] = e.Value
	}
	if kinds["card"] != "tok_stolen" || kinds["device"] != device || len(list) != 2 {
		t.Fatalf("blocklist %+v: want the card and the device only", list)
	}
	if r := f.check(t, uuid.New(), "tok_stolen", &antifraudv1.Customer{DeviceId: "dev_other"}); !declined(r, antifraud.RuleBlocklist) {
		t.Fatalf("same card, new device: %v", r)
	}
	if r := f.check(t, uuid.New(), "tok_new", &antifraudv1.Customer{DeviceId: device}); !declined(r, antifraud.RuleBlocklist) {
		t.Fatalf("new card, same device: %v", r)
	}
}
