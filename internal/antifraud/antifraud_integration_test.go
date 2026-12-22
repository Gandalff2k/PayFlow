//go:build integration

package antifraud_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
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
	client  antifraudv1.AntifraudServiceClient
	store   *antifraud.Store
	rules   *antifraud.Rules
	svc     *antifraud.Service
	signals *antifraud.RedisSignals
	rdb     *redis.Client
	pool    *pgxpool.Pool
}

// limits are the original velocity rules' parameters; defaultLimits are the seeded ones.
type limits struct {
	Window      time.Duration
	DeviceCards int
	IPCards     int
}

var defaultLimits = limits{Window: 10 * time.Minute, DeviceCards: 3, IPCards: 5}

// start runs antifraud over a real gRPC server on a free port. Each test has its own database and
// Redis database, so counters and links never leak between tests.
func start(t *testing.T, l limits) fixture {
	t.Helper()
	_, pool := pg.NewDatabase(t, migrations.Antifraud())
	opts, err := redis.ParseURL(rd.URL)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { _ = rdb.Close() })
	if err = rdb.FlushDB(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
	store := antifraud.NewStore(pool)
	signals := antifraud.NewRedisSignals(rdb, time.Hour, 50)
	rules := antifraud.NewRules(store, signals, time.Hour, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	f := fixture{store: store, rules: rules, signals: signals, rdb: rdb, pool: pool}
	if l != defaultLimits {
		f.setRule(t, antifraud.RuleDeviceCardVelocity, antifraud.KindVelocity, fmt.Sprintf(`{"key": "device", "count": "distinct_cards", "window": %q, "threshold": %d}`, l.Window, l.DeviceCards), antifraud.ActionDecline, 0)
		f.setRule(t, antifraud.RuleIPCardVelocity, antifraud.KindVelocity, fmt.Sprintf(`{"key": "ip", "count": "distinct_cards", "window": %q, "threshold": %d}`, l.Window, l.IPCards), antifraud.ActionDecline, 0)
	}
	f.reload(t)
	svc := antifraud.NewService(store, rules, signals, map[string]string{"m_3ds": antifraud.ThreeDSAlways, "m_risk": antifraud.ThreeDSRisk}, prometheus.NewRegistry())
	f.svc = svc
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
	// WaitForReady: the server may still be binding the port when the first test call goes out.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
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
	f.client = antifraudv1.NewAntifraudServiceClient(conn)
	return f
}

// setRule puts a new version of a rule in use at once: created in shadow, activated with no volume
// required.
func (f fixture) setRule(t *testing.T, id, kind, params, action string, weight int) antifraud.Rule {
	t.Helper()
	v, err := f.store.CreateVersion(t.Context(), antifraud.Rule{RuleID: id, Kind: kind, Params: json.RawMessage(params),
		Action: action, Weight: weight, AppliesTo: antifraud.AppliesAll})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.store.Activate(t.Context(), id, v.Version, 0); err != nil {
		t.Fatal(err)
	}
	f.reload(t)
	return v
}

func (f fixture) reload(t *testing.T) {
	t.Helper()
	if err := f.rules.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
}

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
	f := start(t, limits{Window: 300 * time.Millisecond, DeviceCards: 1, IPCards: 100})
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
	f.reload(t)
	if r := f.check(t, uuid.New(), "tok_x", &antifraudv1.Customer{Email: "bad@example.com"}); !declined(r, antifraud.RuleBlocklist) {
		t.Fatalf("blocklisted email: %v", r)
	}
	// Another card: tok_x is now linked to the blocked email, which link_to_blocked would catch.
	if r := f.check(t, uuid.New(), "tok_y", &antifraudv1.Customer{Email: "good@example.com"}); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("clean email: %v", r)
	}
}

func TestRepeatedCheckReturnsTheFirstDecisionWithoutCounting(t *testing.T) {
	f := start(t, limits{Window: time.Minute, DeviceCards: 1, IPCards: 100})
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
	f := start(t, limits{Window: time.Minute, DeviceCards: 1, IPCards: 100})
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
	f.reload(t)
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
	f.reload(t)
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

func TestThreeDSPolicyAlways(t *testing.T) {
	f := start(t, defaultLimits)
	check := func(merchant string, initiator antifraudv1.Initiator, device string) *antifraudv1.CheckResponse {
		t.Helper()
		resp, err := f.client.Check(t.Context(), &antifraudv1.CheckRequest{
			PaymentId: uuid.NewString(), MerchantId: merchant, CardToken: "tok_" + uuid.NewString(),
			Amount: &antifraudv1.Money{Minor: 1000, Currency: "USD"}, Initiator: initiator,
			Customer: &antifraudv1.Customer{DeviceId: device},
		})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	device := "dev_" + uuid.NewString()
	if r := check("m_3ds", antifraudv1.Initiator_INITIATOR_CUSTOMER, device); r.GetDecision() != antifraudv1.Decision_DECISION_CHALLENGE {
		t.Fatalf("always merchant, CIT: %v", r)
	}
	if r := check("m_3ds", antifraudv1.Initiator_INITIATOR_MERCHANT, ""); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("always merchant, renewal: %v", r)
	}
	if r := check("m_test", antifraudv1.Initiator_INITIATOR_CUSTOMER, ""); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("merchant without a policy: %v", r)
	}
	for range 2 {
		check("m_3ds", antifraudv1.Initiator_INITIATOR_CUSTOMER, device)
	}
	if r := check("m_3ds", antifraudv1.Initiator_INITIATOR_CUSTOMER, device); r.GetDecision() != antifraudv1.Decision_DECISION_DECLINE {
		t.Fatalf("a declining rule still declines: %v", r)
	}
}

func (f fixture) checkAs(t *testing.T, merchant string, paymentID uuid.UUID, card string, customer *antifraudv1.Customer, minor int64) *antifraudv1.CheckResponse {
	t.Helper()
	resp, err := f.client.Check(t.Context(), &antifraudv1.CheckRequest{
		PaymentId: paymentID.String(), MerchantId: merchant, CardToken: card, Customer: customer,
		Amount: &antifraudv1.Money{Minor: minor, Currency: "USD"}, Initiator: antifraudv1.Initiator_INITIATOR_CUSTOMER,
	})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestShadowVersionChangesNothingUntilActivated(t *testing.T) {
	f := start(t, defaultLimits)
	strict, err := f.store.CreateVersion(t.Context(), antifraud.Rule{RuleID: antifraud.RuleDeviceCardVelocity, Kind: antifraud.KindVelocity,
		Params: json.RawMessage(`{"key": "device", "count": "distinct_cards", "window": "10m", "threshold": 1}`), Action: antifraud.ActionDecline, AppliesTo: antifraud.AppliesAll})
	if err != nil || strict.Version != 2 || strict.Mode != antifraud.ModeShadow {
		t.Fatalf("new version: %+v %v", strict, err)
	}
	f.reload(t)
	device := &antifraudv1.Customer{DeviceId: "dev_" + uuid.NewString()}
	f.check(t, uuid.New(), "tok_s1", device)
	second := uuid.New()
	if r := f.check(t, second, "tok_s2", device); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("a shadow version must not decide: %v", r)
	}
	rec, _, err := f.store.Decision(t.Context(), second)
	if err != nil || rec.Decision != antifraud.Approve || rec.ShadowDecision != antifraud.Decline {
		t.Fatalf("stored decision: %+v %v", rec, err)
	}
	hits, err := f.store.HitsAfter(t.Context(), antifraud.HitsCursor{}, 100)
	if err != nil {
		t.Fatal(err)
	}
	last := hits[len(hits)-1]
	if last.PaymentID != second || len(last.Hits) != 1 || last.Hits[0] != (antifraud.Hit{RuleID: antifraud.RuleDeviceCardVelocity, Version: 2, Mode: antifraud.ModeShadow}) {
		t.Fatalf("hits of the second check: %+v", last)
	}

	if _, err = f.store.Activate(t.Context(), antifraud.RuleDeviceCardVelocity, 2, 100); !errors.Is(err, antifraud.ErrShadowVolume) {
		t.Fatalf("activation before the volume: %v", err)
	}
	if _, err = f.store.Activate(t.Context(), antifraud.RuleDeviceCardVelocity, 2, 2); err != nil {
		t.Fatalf("activation: %v", err)
	}
	if _, err = f.store.Activate(t.Context(), antifraud.RuleDeviceCardVelocity, 2, 2); !errors.Is(err, antifraud.ErrRuleMode) {
		t.Fatalf("activating an active version: %v", err)
	}
	f.reload(t)
	rules, err := f.store.ListRules(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	modes := map[int]string{}
	for _, r := range rules {
		if r.RuleID == antifraud.RuleDeviceCardVelocity {
			modes[r.Version] = r.Mode
		}
	}
	if modes[1] != antifraud.ModeRetired || modes[2] != antifraud.ModeActive {
		t.Fatalf("modes after activation: %v", modes)
	}
	other := &antifraudv1.Customer{DeviceId: "dev_" + uuid.NewString()}
	f.check(t, uuid.New(), "tok_o1", other)
	if r := f.check(t, uuid.New(), "tok_o2", other); !declined(r, antifraud.RuleDeviceCardVelocity) {
		t.Fatalf("the activated version must decide: %v", r)
	}
}

func TestReplicasReloadWithinTwoSeconds(t *testing.T) {
	f := start(t, defaultLimits)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	replicas := make([]*antifraud.Rules, 2)
	for i := range replicas {
		replicas[i] = antifraud.NewRules(f.store, f.signals, 50*time.Millisecond, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
		if err := replicas[i].Load(t.Context()); err != nil {
			t.Fatal(err)
		}
		go func() { _ = replicas[i].Run(ctx) }()
	}
	before := replicas[0].Current().Version
	if _, err := f.store.SetScoring(t.Context(), antifraud.Scoring{ChallengeAt: 30, DeclineAt: 90}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for _, r := range replicas {
		for r.Current().Version == before || r.Current().Scoring.DeclineAt != 90 {
			if time.Now().After(deadline) {
				t.Fatalf("replica still on ruleset %d", r.Current().Version)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestLinkToBlockedCatchesANewDevice(t *testing.T) {
	f := start(t, defaultLimits)
	ring := "ring@example.net"
	if r := f.check(t, uuid.New(), "tok_ring_1", &antifraudv1.Customer{DeviceId: "dev_ring_1", Email: ring}); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("first ring payment: %v", r)
	}
	// What a lost fraud dispute does: the card is blocked.
	if err := f.store.Block(t.Context(), antifraud.BlocklistEntry{Kind: "card", Value: "tok_ring_1"}); err != nil {
		t.Fatal(err)
	}
	f.reload(t)
	if r := f.check(t, uuid.New(), "tok_ring_2", &antifraudv1.Customer{DeviceId: "dev_ring_2", Email: ring}); !declined(r, antifraud.RuleLinkToBlocked) || r.GetScore() != 80 {
		t.Fatalf("new card and device, same email (1 hop): %v", r)
	}
	if r := f.check(t, uuid.New(), "tok_ring_3", &antifraudv1.Customer{DeviceId: "dev_ring_2", Email: "fresh@example.net"}); !declined(r, antifraud.RuleLinkToBlocked) {
		t.Fatalf("device linked to the ring's email (2 hops): %v", r)
	}
	if r := f.check(t, uuid.New(), "tok_clean", &antifraudv1.Customer{DeviceId: "dev_clean", Email: "clean@example.com"}); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE || r.GetScore() != 0 {
		t.Fatalf("an unrelated customer: %v", r)
	}
	// An IP is never a link: an office's other customers stay clean.
	f.check(t, uuid.New(), "tok_office_1", &antifraudv1.Customer{DeviceId: "dev_office_1", Ip: "192.0.2.1"})
	if err := f.store.Block(t.Context(), antifraud.BlocklistEntry{Kind: "card", Value: "tok_office_1"}); err != nil {
		t.Fatal(err)
	}
	f.reload(t)
	if r := f.check(t, uuid.New(), "tok_office_2", &antifraudv1.Customer{DeviceId: "dev_office_2", Ip: "192.0.2.1"}); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("same IP only: %v", r)
	}
}

func TestLinkSearchFanoutIsCapped(t *testing.T) {
	f := start(t, defaultLimits)
	busy := "shared@example.com"
	for i := range 5 {
		f.check(t, uuid.New(), fmt.Sprint("tok_busy_", i), &antifraudv1.Customer{Email: busy})
	}
	narrow := antifraud.NewRedisSignals(f.rdb, time.Hour, 2)
	g, err := narrow.Gather(t.Context(), time.Now(), antifraud.Request{PaymentID: uuid.New(), CardToken: "tok_new", Email: busy}, f.rules.Current())
	if err != nil || !g.FanoutCapped {
		t.Fatalf("a node with 6 links searched 2 at a time: %+v %v", g, err)
	}
}

func TestBankDeclinesPerDevice(t *testing.T) {
	f := start(t, defaultLimits)
	f.setRule(t, "device_declines", antifraud.KindVelocity, `{"key": "device", "count": "declines", "window": "10m", "threshold": 1}`, antifraud.ActionDecline, 0)
	counter := antifraud.NewDeclineCounter(f.store, f.signals, f.svc, prometheus.NewRegistry())
	device := &antifraudv1.Customer{DeviceId: "dev_" + uuid.NewString()}
	paid := []uuid.UUID{uuid.New(), uuid.New()}
	for i, id := range paid {
		f.check(t, id, fmt.Sprint("tok_dead_", i), device)
	}
	deliver := func(id uuid.UUID, bank string) kafka.Outcome {
		t.Helper()
		data, _ := json.Marshal(contracts.PaymentDeclined{PaymentID: id, MerchantID: "m_test", Amount: money.New(1000, money.USD),
			Decline: contracts.Decline{Category: "soft", Code: "do_not_honor", Bank: bank}})
		b, _ := json.Marshal(contracts.Envelope{EventID: uuid.New(), Type: contracts.TypePaymentDeclined, SchemaVersion: 1, OccurredAt: time.Now(), Data: data})
		out, err := counter.Handle(t.Context(), &kgo.Record{Value: b})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	if out := deliver(paid[0], ""); out != kafka.Ignored {
		t.Fatalf("a decline that reached no bank: %s", out)
	}
	if out := deliver(uuid.New(), "bank_a"); out != kafka.Ignored {
		t.Fatalf("a payment antifraud never checked: %s", out)
	}
	deliver(paid[0], "bank_a")
	deliver(paid[0], "bank_a") // redelivered: counted once
	if r := f.check(t, uuid.New(), "tok_dead_0", device); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("one decline on the device: %v", r)
	}
	deliver(paid[1], "bank_b")
	if r := f.check(t, uuid.New(), "tok_dead_1", device); !declined(r, "device_declines") {
		t.Fatalf("two declines on the device: %v", r)
	}
}

func TestRiskPolicyChallengesTheBand(t *testing.T) {
	f := start(t, defaultLimits)
	f.setRule(t, "big_amount", antifraud.KindAmount, `{"currency": "USD", "threshold_minor": 50000}`, antifraud.ActionScore, 50)
	if r := f.checkAs(t, "m_risk", uuid.New(), "tok_small", nil, 1000); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("below the band: %v", r)
	}
	if r := f.checkAs(t, "m_risk", uuid.New(), "tok_big", nil, 60000); r.GetDecision() != antifraudv1.Decision_DECISION_CHALLENGE || r.GetScore() != 50 {
		t.Fatalf("in the band, risk merchant: %v", r)
	}
	if r := f.checkAs(t, "m_test", uuid.New(), "tok_big_2", nil, 60000); r.GetDecision() != antifraudv1.Decision_DECISION_APPROVE {
		t.Fatalf("in the band, merchant without 3DS: %v", r)
	}
}

func TestCheckLatencyWithAllRules(t *testing.T) {
	f := start(t, defaultLimits)
	f.setRule(t, "device_declines", antifraud.KindVelocity, `{"key": "device", "count": "declines", "window": "10m", "threshold": 3}`, antifraud.ActionScore, 30)
	f.setRule(t, "email_attempts", antifraud.KindVelocity, `{"key": "email", "count": "attempts", "window": "1h", "threshold": 20}`, antifraud.ActionScore, 20)
	// A graph with busy nodes: 20 emails each shared by 40 cards and devices.
	for i := range 800 {
		f.check(t, uuid.New(), fmt.Sprint("tok_g_", i), &antifraudv1.Customer{DeviceId: fmt.Sprint("dev_g_", i), Email: fmt.Sprintf("e%02d@example.com", i%20), Ip: "198.51.100.1"})
	}
	var took []time.Duration
	for i := range 300 {
		start := time.Now()
		f.check(t, uuid.New(), fmt.Sprint("tok_p_", i), &antifraudv1.Customer{DeviceId: fmt.Sprint("dev_g_", i), Email: fmt.Sprintf("e%02d@example.com", i%20), Ip: "198.51.100.2"})
		took = append(took, time.Since(start))
	}
	slices.Sort(took)
	if p99 := took[len(took)*99/100]; p99 > 50*time.Millisecond {
		t.Fatalf("Check p99 %v, budget 50ms", p99)
	} else {
		t.Logf("Check p99 %v (client side, -race)", p99)
	}
}

func TestRuleHitsPagesKeepDecisionsWithTheSameTime(t *testing.T) {
	f := start(t, defaultLimits)
	for range 5 {
		f.check(t, uuid.New(), "tok_"+uuid.NewString(), &antifraudv1.Customer{DeviceId: "dev_" + uuid.NewString()})
	}
	// Two replicas deciding in the same microsecond.
	if _, err := f.pool.Exec(t.Context(), `UPDATE decisions SET created_at = '2026-12-03T10:00:00Z'`); err != nil {
		t.Fatal(err)
	}
	seen := map[uuid.UUID]bool{}
	var cursor antifraud.HitsCursor
	for range 10 {
		page, err := f.store.HitsAfter(t.Context(), cursor, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		for _, d := range page {
			if seen[d.PaymentID] {
				t.Fatalf("decision %s on two pages", d.PaymentID)
			}
			seen[d.PaymentID] = true
		}
		last := page[len(page)-1]
		cursor = antifraud.HitsCursor{CreatedAt: last.CreatedAt, PaymentID: last.PaymentID}
	}
	if len(seen) != 5 {
		t.Fatalf("paged through %d of 5 decisions", len(seen))
	}
}

func TestErasureForgetsTheCustomerButKeepsTheBlocklist(t *testing.T) {
	f := start(t, defaultLimits)
	ctx := t.Context()
	erased, kept, blocked := uuid.New(), uuid.New(), uuid.New()
	f.check(t, erased, "tok_e", &antifraudv1.Customer{Email: "gone@example.com", DeviceId: "dev_gone", Ip: "198.51.100.7"})
	f.check(t, kept, "tok_k", &antifraudv1.Customer{Email: "stay@example.com", DeviceId: "dev_gone"})
	f.check(t, blocked, "tok_b", &antifraudv1.Customer{Email: "fraud@example.com"})
	if err := f.store.Block(ctx, antifraud.BlocklistEntry{Kind: "email", Value: "fraud@example.com"}); err != nil {
		t.Fatal(err)
	}

	eraser := antifraud.NewEraser(f.store, f.rdb, prometheus.NewRegistry())
	event := contracts.CustomerErased{ErasureID: uuid.New(), MerchantID: "m_test", PaymentIDs: []uuid.UUID{erased, blocked}}
	for range 2 { // a redelivery applies again without failing
		if err := eraser.Erase(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	r, _, err := f.store.Decision(ctx, erased)
	if err != nil || r.Email != "" || r.DeviceID != "" || r.IP != "" || r.CardToken != "tok_e" || r.Decision != antifraud.Approve {
		t.Fatalf("erased decision: %+v %v", r, err)
	}
	if r, _, _ = f.store.Decision(ctx, kept); r.Email != "stay@example.com" || r.DeviceID != "dev_gone" {
		t.Fatalf("other customer's decision: %+v", r)
	}
	for _, key := range []string{"af:l:email:gone@example.com", "af:l:device:dev_gone", "af:v:ip:distinct_cards:198.51.100.7", "af:v:device:distinct_cards:dev_gone"} {
		if n, err := f.rdb.Exists(ctx, key).Result(); err != nil || n != 0 {
			t.Fatalf("%s still in redis: %d %v", key, n, err)
		}
	}
	if is, err := f.rdb.SIsMember(ctx, "af:l:card:tok_k", "device:dev_gone").Result(); err != nil || is {
		t.Fatalf("erased device still linked from another card: %v %v", is, err)
	}
	if entries, err := f.store.Blocklist(ctx); err != nil || len(entries) != 1 || entries[0].Value != "fraud@example.com" {
		t.Fatalf("blocklist: %+v %v", entries, err)
	}
	var applied int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE topic = $1 AND payload->>'type' = $2`,
		contracts.TopicCustomersEvents, contracts.TypeCustomerErasureApplied).Scan(&applied); err != nil || applied != 2 {
		t.Fatalf("erasure_applied events: %d %v", applied, err)
	}
}

func TestCheckReturnsRuleVersions(t *testing.T) {
	f := start(t, defaultLimits)
	if err := f.store.Block(t.Context(), antifraud.BlocklistEntry{Kind: "card", Value: "tok_blocked"}); err != nil {
		t.Fatal(err)
	}
	f.reload(t)
	id := uuid.New()
	first := f.check(t, id, "tok_blocked", nil)
	again := f.check(t, id, "tok_blocked", nil)
	for _, r := range []*antifraudv1.CheckResponse{first, again} {
		if len(r.GetHits()) != 1 || r.GetHits()[0].GetRuleId() != antifraud.RuleBlocklist || r.GetHits()[0].GetVersion() < 1 || r.GetRulesetVersion() < 1 {
			t.Fatalf("hits: %v", r)
		}
	}
}
