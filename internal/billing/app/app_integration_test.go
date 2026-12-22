//go:build integration

package app_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Gandalff2k/PayFlow/internal/billing/app"
	"github.com/Gandalff2k/PayFlow/internal/billing/consumer"
	"github.com/Gandalff2k/PayFlow/internal/billing/domain"
	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/kafka"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/scheduler"
	"github.com/Gandalff2k/PayFlow/internal/platform/testinfra"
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
	t    *testing.T
	pool *pgxpool.Pool
	svc  *app.Service
	h    consumer.Handler
}

func setup(t *testing.T) env {
	return setupWith(t, domain.StrategyMode(domain.StrategyFixed))
}

var smartRule = domain.SmartRule{
	Codes:   map[string]domain.RetryRule{"insufficient_funds": {AfterPayday: true, Offset: 5 * time.Minute}},
	Default: domain.RetryRule{Offset: 2 * time.Hour},
}

func setupWith(t *testing.T, mode domain.StrategyMode) env {
	t.Helper()
	_, pool := pg.NewDatabase(t, migrations.Billing())
	retries := domain.Retries{Fixed: domain.RetryPolicy{time.Hour, time.Hour}, Smart: smartRule, Paydays: domain.Every(24 * time.Hour)}
	svc := app.NewService(pool, retries, mode, prometheus.NewRegistry())
	w := scheduler.NewWorker(pool, scheduler.Config{PollInterval: 20 * time.Millisecond, BatchSize: 10, MaxAttempts: 3, BaseBackoff: time.Second},
		map[string]scheduler.Handler{app.TaskRenewal: svc.RenewalDue}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _ = w.Run(ctx) })
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	return env{t: t, pool: pool, svc: svc, h: consumer.Handler{Pool: pool, Billing: svc}}
}

func (e env) subscription(token string) uuid.UUID {
	e.t.Helper()
	return e.subscriptionFor(token, "cus_1")
}

func (e env) subscriptionFor(token, customer string) uuid.UUID {
	e.t.Helper()
	plan, err := e.svc.CreatePlan(e.t.Context(), "m_b", "plan-"+token, app.PlanInput{
		Name: "Pro", Amount: money.New(999, money.USD), Interval: domain.IntervalMonth, IntervalCount: 1,
	})
	if err != nil || plan.Status != http.StatusCreated {
		e.t.Fatalf("plan: %d %s %v", plan.Status, plan.Body, err)
	}
	var p app.Plan
	_ = json.Unmarshal(plan.Body, &p)
	resp, err := e.svc.CreateSubscription(e.t.Context(), "m_b", "sub-"+token, app.SubscriptionInput{PlanID: p.ID, CustomerRef: customer, CardToken: token})
	if err != nil || resp.Status != http.StatusCreated {
		e.t.Fatalf("subscription: %d %s %v", resp.Status, resp.Body, err)
	}
	var s app.SubscriptionJSON
	_ = json.Unmarshal(resp.Body, &s)
	if s.Status != domain.StatusIncomplete {
		e.t.Fatalf("new subscription %s", s.Status)
	}
	return s.ID
}

func (e env) get(id uuid.UUID) app.SubscriptionJSON {
	e.t.Helper()
	s, found, err := e.svc.Get(e.t.Context(), "m_b", id)
	if err != nil || !found {
		e.t.Fatalf("get: %v %v", found, err)
	}
	return s
}

// pendingRenewal waits for the scheduler to emit renewal_due and returns it.
func (e env) pendingRenewal(id uuid.UUID, period, attempt int) uuid.UUID {
	e.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, r := range e.get(id).Renewals {
			if r.Period == period && r.Attempt == attempt && r.Status == domain.RenewalPending {
				return r.RenewalID
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	e.t.Fatalf("no pending renewal %d/%d", period, attempt)
	return uuid.Nil
}

func (e env) makeDue(id uuid.UUID) {
	e.t.Helper()
	if _, err := e.pool.Exec(e.t.Context(), `UPDATE scheduled_tasks SET due_at = now() WHERE key = $1`, id.String()); err != nil {
		e.t.Fatal(err)
	}
}

func (e env) deliver(typ string, data any) (uuid.UUID, kafka.Outcome) {
	e.t.Helper()
	return e.deliverAt(time.Now(), typ, data)
}

func (e env) deliverAt(occurredAt time.Time, typ string, data any) (uuid.UUID, kafka.Outcome) {
	e.t.Helper()
	raw, _ := json.Marshal(data)
	eventID := uuid.New()
	value, _ := json.Marshal(contracts.Envelope{EventID: eventID, Type: typ, SchemaVersion: 1, OccurredAt: occurredAt, Data: raw})
	return eventID, e.redeliver(value)
}

func (e env) redeliver(value []byte) kafka.Outcome {
	e.t.Helper()
	out, err := e.h.Handle(e.t.Context(), &kgo.Record{Value: value})
	if err != nil {
		e.t.Fatal(err)
	}
	return out
}

func captured(renewalID uuid.UUID) (string, any) {
	return contracts.TypePaymentCaptured, contracts.PaymentCaptured{PaymentID: uuid.New(), MerchantID: "m_b", RenewalID: &renewalID,
		Amount: money.New(999, money.USD), Fee: money.New(59, money.USD), Initiator: contracts.InitiatorMerchant}
}

func declined(renewalID uuid.UUID, category string) (string, any) {
	return declinedWith(renewalID, category, "insufficient_funds")
}

func declinedWith(renewalID uuid.UUID, category, code string) (string, any) {
	return contracts.TypePaymentDeclined, contracts.PaymentDeclined{PaymentID: uuid.New(), MerchantID: "m_b", RenewalID: &renewalID, Amount: money.New(999, money.USD),
		Decline: contracts.Decline{Category: category, Code: code, Bank: "bank_a"}}
}

func (e env) outboxTypes(id uuid.UUID) []string {
	e.t.Helper()
	rows, err := e.pool.Query(e.t.Context(), `SELECT headers->>'type' FROM outbox WHERE key = $1 ORDER BY id`, id.String())
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		_ = rows.Scan(&s)
		out = append(out, s)
	}
	return out
}

func TestFailedMonthRecoveredByRetry(t *testing.T) {
	e := setup(t)
	id := e.subscription("tok_ok")

	first := e.pendingRenewal(id, 1, 1)
	if _, out := e.deliver(captured(first)); out != kafka.Applied {
		t.Fatalf("captured: %s", out)
	}
	s := e.get(id)
	if s.Status != domain.StatusActive || s.PaidPeriods != 1 || s.NextRenewalAt == nil || !s.NextRenewalAt.Equal(s.CurrentPeriod.End) {
		t.Fatalf("after first payment: %+v", s)
	}

	e.makeDue(id)
	second := e.pendingRenewal(id, 2, 1)
	typ, data := declined(second, "soft")
	eventID, out := e.deliver(typ, data)
	if out != kafka.Applied {
		t.Fatalf("declined: %s", out)
	}
	if s = e.get(id); s.Status != domain.StatusPastDue || s.NextRenewalAt == nil || time.Until(*s.NextRenewalAt) < 50*time.Minute {
		t.Fatalf("after soft decline: %+v", s)
	}
	raw, _ := json.Marshal(data)
	dup, _ := json.Marshal(contracts.Envelope{EventID: eventID, Type: typ, SchemaVersion: 1, OccurredAt: time.Now(), Data: raw})
	if out := e.redeliver(dup); out != kafka.Duplicate {
		t.Fatalf("redelivered decline: %s", out)
	}
	if _, out := e.deliver(captured(second)); out != kafka.Applied {
		t.Fatalf("stale outcome must be absorbed, got %s", out)
	}
	if s = e.get(id); s.Status != domain.StatusPastDue {
		t.Fatalf("a second outcome for a settled renewal changed the subscription: %s", s.Status)
	}

	e.makeDue(id)
	retry := e.pendingRenewal(id, 2, 2)
	e.deliver(captured(retry))
	if s = e.get(id); s.Status != domain.StatusActive || s.PaidPeriods != 2 {
		t.Fatalf("after retry: %+v", s)
	}
	want := []string{
		contracts.TypeRenewalDue, contracts.TypeSubscriptionActivated,
		contracts.TypeRenewalDue, contracts.TypeSubscriptionPastDue,
		contracts.TypeRenewalDue, contracts.TypeSubscriptionRenewed,
	}
	if got := e.outboxTypes(id); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("events %v\nwant %v", got, want)
	}
}

func TestHardDeclineSuspendsAndCancelIsFinal(t *testing.T) {
	e := setup(t)
	id := e.subscription("tok_stolen")
	e.deliver(declined(e.pendingRenewal(id, 1, 1), "hard"))
	s := e.get(id)
	if s.Status != domain.StatusSuspended || s.EndReason != domain.ReasonHardDecline || s.NextRenewalAt != nil {
		t.Fatalf("after hard decline: %+v", s)
	}
	resp, err := e.svc.Cancel(t.Context(), "m_b", id)
	if err != nil || resp.Status != http.StatusConflict {
		t.Fatalf("cancel suspended: %d %v", resp.Status, err)
	}

	other := e.subscription("tok_other")
	e.deliver(captured(e.pendingRenewal(other, 1, 1)))
	resp, err = e.svc.Cancel(t.Context(), "m_b", other)
	if err != nil || resp.Status != http.StatusOK {
		t.Fatalf("cancel: %d %s %v", resp.Status, resp.Body, err)
	}
	if s := e.get(other); s.Status != domain.StatusCanceled || s.NextRenewalAt != nil {
		t.Fatalf("after cancel: %+v", s)
	}
}

func TestPaymentWithoutRenewalIsIgnored(t *testing.T) {
	e := setup(t)
	_, out := e.deliver(contracts.TypePaymentCaptured, contracts.PaymentCaptured{PaymentID: uuid.New(), MerchantID: "m_b",
		Amount: money.New(100, money.USD), Fee: money.New(33, money.USD)})
	if out != kafka.Ignored {
		t.Fatalf("one-time payment: %s", out)
	}
	unknown := uuid.New()
	if _, out := e.deliver(captured(unknown)); out != kafka.Ignored {
		t.Fatalf("unknown renewal: %s", out)
	}
}

// Cancel arriving while a worker runs the subscription's renewal task: the worker holds the task
// row and then locks the subscription, so Cancel must wait on the task row rather than deadlock.
func TestCancelWhileRenewalTaskRuns(t *testing.T) {
	ctx := t.Context()
	_, pool := pg.NewDatabase(t, migrations.Billing())
	svc := app.NewService(pool, domain.Retries{Fixed: domain.RetryPolicy{time.Hour}}, domain.StrategyMode(domain.StrategyFixed), prometheus.NewRegistry())
	planResp, err := svc.CreatePlan(ctx, "m_c", "plan", app.PlanInput{Name: "Pro", Amount: money.New(999, money.USD), Interval: domain.IntervalMonth, IntervalCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	var plan app.Plan
	_ = json.Unmarshal(planResp.Body, &plan)
	subResp, err := svc.CreateSubscription(ctx, "m_c", "sub", app.SubscriptionInput{PlanID: plan.ID, CustomerRef: "cus", CardToken: "tok_ok"})
	if err != nil {
		t.Fatal(err)
	}
	var sub app.SubscriptionJSON
	_ = json.Unmarshal(subResp.Body, &sub)

	// What the scheduler worker does: claim the task, delete it, run the handler, all in one tx.
	worker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = worker.Rollback(ctx) }()
	var task scheduler.Task
	if err = worker.QueryRow(ctx, `SELECT id, kind, key, due_at, payload, attempts FROM scheduled_tasks FOR UPDATE`).
		Scan(&task.ID, &task.Kind, &task.Key, &task.DueAt, &task.Payload, &task.Attempts); err != nil {
		t.Fatal(err)
	}
	if _, err = worker.Exec(ctx, `DELETE FROM scheduled_tasks WHERE id = $1`, task.ID); err != nil {
		t.Fatal(err)
	}

	canceled := make(chan app.Response, 1)
	cancelErr := make(chan error, 1)
	go func() {
		resp, cErr := svc.Cancel(ctx, "m_c", sub.ID)
		canceled <- resp
		cancelErr <- cErr
	}()
	time.Sleep(300 * time.Millisecond) // Cancel is now waiting for a lock
	if err = svc.RenewalDue(ctx, worker, task); err != nil {
		t.Fatalf("renewal task: %v", err)
	}
	if err = worker.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	resp := <-canceled
	if err = <-cancelErr; err != nil || resp.Status != http.StatusOK {
		t.Fatalf("cancel: %d %s %v", resp.Status, resp.Body, err)
	}
	got, _, err := svc.Get(ctx, "m_c", sub.ID)
	if err != nil || got.Status != domain.StatusCanceled || got.NextRenewalAt != nil {
		t.Fatalf("after cancel: %+v %v", got, err)
	}
}

// The retry delay counts from the decline, so a consumer that is behind does not push it out.
func TestRetryCountsFromTheDecline(t *testing.T) {
	e := setup(t)
	id := e.subscription("tok_late")
	declinedAt := time.Now().Add(-30 * time.Minute)
	typ, data := declined(e.pendingRenewal(id, 1, 1), "soft")
	if _, out := e.deliverAt(declinedAt, typ, data); out != kafka.Applied {
		t.Fatalf("declined: %s", out)
	}
	s := e.get(id)
	want := declinedAt.Add(time.Hour) // setup's retry policy: 1h before attempt 2
	if s.NextRenewalAt == nil || s.NextRenewalAt.Sub(want).Abs() > time.Second {
		t.Fatalf("next retry at %v, want %v", s.NextRenewalAt, want)
	}
}

func TestLostDisputeCancelsTheSubscription(t *testing.T) {
	e := setup(t)
	id := e.subscription("tok_ok")
	renewal := e.pendingRenewal(id, 1, 1)
	e.deliver(captured(renewal))
	if s := e.get(id); s.Status != domain.StatusActive {
		t.Fatalf("before the dispute: %s", s.Status)
	}
	lost := contracts.DisputeLost{DisputeID: uuid.New(), PaymentID: uuid.New(), MerchantID: "m_b", Amount: money.New(999, money.USD),
		Fee: money.New(1500, money.USD), Resolution: contracts.ResolutionDeadline, SubscriptionID: &id}
	raw, _ := json.Marshal(lost)
	value, _ := json.Marshal(contracts.Envelope{EventID: uuid.New(), Type: contracts.TypeDisputeLost, SchemaVersion: 1, Data: raw})
	if out := e.redeliver(value); out != kafka.Applied {
		t.Fatalf("first delivery: %s", out)
	}
	if out := e.redeliver(value); out != kafka.Duplicate {
		t.Fatalf("redelivery: %s", out)
	}
	s := e.get(id)
	if s.Status != domain.StatusCanceled || s.EndReason != domain.ReasonDisputeLost {
		t.Fatalf("after the dispute: %s %s", s.Status, s.EndReason)
	}
	var tasks int
	_ = e.pool.QueryRow(t.Context(), `SELECT count(*) FROM scheduled_tasks WHERE key = $1`, id.String()).Scan(&tasks)
	if tasks != 0 {
		t.Fatalf("renewal still scheduled after cancel: %d", tasks)
	}
	// A second lost dispute on the same subscription changes nothing.
	if _, out := e.deliver(contracts.TypeDisputeLost, contracts.DisputeLost{DisputeID: uuid.New(), PaymentID: uuid.New(), Amount: money.New(1, money.USD), Fee: money.New(0, money.USD), SubscriptionID: &id}); out != kafka.Applied {
		t.Fatalf("second dispute: %s", out)
	}
	if got := e.outboxTypes(id); got[len(got)-1] != contracts.TypeSubscriptionCanceled || count(got, contracts.TypeSubscriptionCanceled) != 1 {
		t.Fatalf("events %v", got)
	}
}

func count(xs []string, x string) int {
	n := 0
	for _, v := range xs {
		if v == x {
			n++
		}
	}
	return n
}

func TestSmartRetryWaitsForPayday(t *testing.T) {
	e := setupWith(t, domain.StrategyMode(domain.StrategySmart))
	id := e.subscription("tok_payday")
	if got := e.get(id).RetryStrategy; got != domain.StrategySmart {
		t.Fatalf("strategy %s", got)
	}
	declinedAt := time.Now()
	typ, data := declinedWith(e.pendingRenewal(id, 1, 1), "soft", "insufficient_funds")
	e.deliverAt(declinedAt, typ, data)
	want := domain.Every(24 * time.Hour).Next(declinedAt).Add(5 * time.Minute)
	if s := e.get(id); s.NextRenewalAt == nil || s.NextRenewalAt.Sub(want).Abs() > time.Second {
		t.Fatalf("insufficient_funds retry at %v, want the payday %v", s.NextRenewalAt, want)
	}

	other := e.subscription("tok_dnh")
	typ, data = declinedWith(e.pendingRenewal(other, 1, 1), "soft", "do_not_honor")
	e.deliverAt(declinedAt, typ, data)
	if s := e.get(other); s.NextRenewalAt == nil || s.NextRenewalAt.Sub(declinedAt.Add(2*time.Hour)).Abs() > time.Second {
		t.Fatalf("other code retry at %v, want the default delay", s.NextRenewalAt)
	}
}

func TestABSplitAndRetryReport(t *testing.T) {
	e := setupWith(t, domain.StrategyAB)
	groups := map[domain.Strategy][]uuid.UUID{}
	for i := 0; len(groups[domain.StrategyFixed]) < 2 || len(groups[domain.StrategySmart]) < 2; i++ {
		id := e.subscriptionFor(fmt.Sprintf("tok_%d", i), "payday-"+fmt.Sprint(i))
		st := e.get(id).RetryStrategy
		groups[st] = append(groups[st], id)
		if i > 50 {
			t.Fatal("ab split put 50 subscriptions in one group")
		}
	}
	// Per group: one period recovered by its first retry, one that ran out of retries.
	for _, st := range []domain.Strategy{domain.StrategyFixed, domain.StrategySmart} {
		recovered, lost := groups[st][0], groups[st][1]
		e.deliver(declined(e.pendingRenewal(recovered, 1, 1), "soft"))
		e.makeDue(recovered)
		e.deliver(captured(e.pendingRenewal(recovered, 1, 2)))

		e.deliver(declined(e.pendingRenewal(lost, 1, 1), "soft"))
		for attempt := 2; attempt <= 3; attempt++ {
			e.makeDue(lost)
			e.deliver(declined(e.pendingRenewal(lost, 1, attempt), "soft"))
		}
		if s := e.get(lost); s.Status != domain.StatusSuspended {
			t.Fatalf("%s: after three declines %s", st, s.Status)
		}
	}
	open := e.subscriptionFor("tok_open", "other-1")
	e.deliver(declined(e.pendingRenewal(open, 1, 1), "soft"))

	rows, err := e.svc.RetryReport(t.Context(), time.Time{}, "payday-")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("want a row per strategy, got %+v", rows)
	}
	for _, r := range rows {
		if r.FailedPeriods != 2 || r.FailedAmount != 1998 || r.RecoveredPeriods != 1 || r.RecoveredAmount != 999 ||
			r.Retries != 3 || r.OpenPeriods != 0 || r.RecoveryRate != 0.5 || r.MedianSecondsToRecov == nil {
			t.Fatalf("%s: %+v", r.Strategy, r)
		}
	}
	all, err := e.svc.RetryReport(t.Context(), time.Time{}, "")
	if err != nil {
		t.Fatal(err)
	}
	var openPeriods int64
	for _, r := range all {
		openPeriods += r.OpenPeriods
	}
	if openPeriods != 1 {
		t.Fatalf("the period waiting for its retry must be open: %+v", all)
	}
}
