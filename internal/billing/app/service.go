package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/billing/domain"
	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/idempotency"
	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
	"github.com/Gandalff2k/PayFlow/internal/platform/scheduler"
)

const TaskRenewal = "renewal"

type Service struct {
	pool     *pgxpool.Pool
	idem     idempotency.Store
	retries  domain.Retries
	strategy domain.StrategyMode
	now      func() time.Time

	transitions *prometheus.CounterVec
	renewals    *prometheus.CounterVec
	retried     *prometheus.CounterVec
	recovered   *prometheus.CounterVec
	failed      *prometheus.CounterVec
}

func NewService(pool *pgxpool.Pool, retries domain.Retries, strategy domain.StrategyMode, reg prometheus.Registerer) *Service {
	s := &Service{
		pool: pool, retries: retries, strategy: strategy, now: time.Now,
		// Plan and subscription creation finish in one transaction, so a key is never left in
		// progress and the lease only matters in theory.
		idem: idempotency.Store{Lease: 30 * time.Second},
		transitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "billing_subscriptions_transitions_total", Help: "Subscription status changes.",
		}, []string{"from", "to"}),
		renewals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "billing_renewals_total", Help: "Renewal outcomes received from payments.",
		}, []string{"result"}),
		retried: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "billing_retries_total", Help: "Retry attempts of declined renewals by strategy, the code that led to the retry, and outcome.",
		}, []string{"strategy", "code", "outcome"}),
		recovered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "billing_recovered_minor_total", Help: "Amount of failed renewals a retry captured, in minor units.",
		}, []string{"strategy", "currency"}),
		failed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "billing_failed_minor_total", Help: "Amount of renewals whose first attempt was declined, in minor units.",
		}, []string{"strategy", "currency"}),
	}
	reg.MustRegister(s.transitions, s.renewals, s.retried, s.recovered, s.failed)
	return s
}

type Response struct {
	Status  int
	Body    []byte
	Outcome string
}

type PlanInput struct {
	Name          string          `json:"name"`
	Amount        money.Amount    `json:"amount"`
	Interval      domain.Interval `json:"interval"`
	IntervalCount int             `json:"interval_count"`
}

func (s *Service) CreatePlan(ctx context.Context, merchantID, key string, in PlanInput) (Response, error) {
	return s.createOnce(ctx, merchantID, key, "/v1/plans", in, func(tx pgx.Tx, id uuid.UUID) (Response, error) {
		p, err := insertPlan(ctx, tx, Plan{ID: id, MerchantID: merchantID, Name: in.Name, Amount: in.Amount,
			Interval: in.Interval, IntervalCount: in.IntervalCount})
		if err != nil {
			return Response{}, fmt.Errorf("insert plan: %w", err)
		}
		return jsonResponse(http.StatusCreated, p, "created"), nil
	})
}

func (s *Service) ListPlans(ctx context.Context, merchantID string) ([]Plan, error) {
	return listPlans(ctx, s.pool, merchantID)
}

type SubscriptionInput struct {
	PlanID      uuid.UUID `json:"plan_id"`
	CustomerRef string    `json:"customer_ref"`
	CardToken   string    `json:"card_token"`
}

// CreateSubscription starts it incomplete and schedules the first charge for now; the first
// payment's outcome activates it like any other renewal.
func (s *Service) CreateSubscription(ctx context.Context, merchantID, key string, in SubscriptionInput) (Response, error) {
	return s.createOnce(ctx, merchantID, key, "/v1/subscriptions", in, func(tx pgx.Tx, id uuid.UUID) (Response, error) {
		logging.SetCorrelationID(ctx, id.String())
		plan, err := getPlan(ctx, tx, merchantID, in.PlanID)
		if errors.Is(err, errNotFound) {
			return ErrorResponse(http.StatusUnprocessableEntity, "plan_not_found", "plan not found", nil), nil
		}
		if err != nil {
			return Response{}, err
		}
		sub := domain.Subscription{
			ID: id, MerchantID: merchantID, PlanID: plan.ID, CustomerRef: in.CustomerRef, CardToken: in.CardToken,
			Status: domain.StatusIncomplete, AnchorAt: s.now().UTC().Truncate(time.Microsecond),
			RetryStrategy: s.strategy.Assign(id),
		}
		if err = insertSubscription(ctx, tx, sub); err != nil {
			return Response{}, err
		}
		if err = scheduleRenewal(ctx, tx, id, domain.Due{Period: 1, Attempt: 1, At: sub.AnchorAt}); err != nil {
			return Response{}, err
		}
		row, err := lockSubscription(ctx, tx, id)
		if err != nil {
			return Response{}, err
		}
		return jsonResponse(http.StatusCreated, subscriptionJSON(row, nil), "created"), nil
	})
}

// createOnce runs create in the same transaction as the idempotency key, so the key is done the
// moment the resource exists.
func (s *Service) createOnce(ctx context.Context, merchantID, key, path string, body any, create func(pgx.Tx, uuid.UUID) (Response, error)) (Response, error) {
	hash, err := idempotency.Hash(http.MethodPost, path, body)
	if err != nil {
		return Response{}, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Response{}, fmt.Errorf("new id: %w", err)
	}
	var resp Response
	err = db.InTx(ctx, s.pool, func(tx pgx.Tx) (txErr error) {
		resp, txErr = s.createInTx(ctx, tx, merchantID, key, hash, id, create)
		return txErr
	})
	return resp, err
}

func (s *Service) createInTx(ctx context.Context, tx pgx.Tx, merchantID, key string, hash []byte, id uuid.UUID, create func(pgx.Tx, uuid.UUID) (Response, error)) (Response, error) {
	claim, err := s.idem.Begin(ctx, tx, merchantID, key, hash, id)
	if err != nil {
		return Response{}, err
	}
	switch claim.Outcome {
	case idempotency.Replay:
		return Response{Status: claim.ResponseCode, Body: claim.ResponseBody, Outcome: "replay"}, nil
	case idempotency.Mismatch:
		return ErrorResponse(http.StatusUnprocessableEntity, "idempotency_key_reused", "this Idempotency-Key was used with a different request", nil), nil
	case idempotency.InProgress, idempotency.TakenOver:
		return ErrorResponse(http.StatusConflict, "request_in_progress", "a request with this Idempotency-Key is still being processed", nil), nil
	}
	resp, err := create(tx, id)
	if err != nil {
		return Response{}, err
	}
	return resp, s.idem.Complete(ctx, tx, merchantID, key, resp.Status, resp.Body)
}

func (s *Service) Cancel(ctx context.Context, merchantID string, id uuid.UUID) (Response, error) {
	logging.SetCorrelationID(ctx, id.String())
	var resp Response
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		row, err := lockForChange(ctx, tx, id)
		if errors.Is(err, errNotFound) || (err == nil && row.MerchantID != merchantID) {
			resp = ErrorResponse(http.StatusNotFound, "subscription_not_found", "subscription not found", nil)
			return nil
		}
		if err != nil {
			return err
		}
		if row.Status == domain.StatusCanceled {
			resp = jsonResponse(http.StatusOK, subscriptionJSON(row, nil), "canceled")
			return nil
		}
		t, err := domain.Cancel(row.Subscription, domain.ReasonMerchant)
		if errors.Is(err, domain.ErrFinal) {
			resp = ErrorResponse(http.StatusConflict, "subscription_ended", "subscription is "+string(row.Status), nil)
			return nil
		}
		if err != nil {
			return err
		}
		if err = s.commitTransition(ctx, tx, row.Subscription, t, id.String()); err != nil {
			return err
		}
		if row, err = lockSubscription(ctx, tx, id); err != nil {
			return err
		}
		resp = jsonResponse(http.StatusOK, subscriptionJSON(row, nil), "canceled")
		return nil
	})
	return resp, err
}

// CancelForDispute ends a subscription whose payment was lost in a dispute: the customer will
// dispute the next renewal too. A subscription that already ended, or is unknown, is left alone.
func (s *Service) CancelForDispute(ctx context.Context, tx pgx.Tx, id uuid.UUID, causation string) error {
	row, err := lockForChange(ctx, tx, id)
	if errors.Is(err, errNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	t, err := domain.Cancel(row.Subscription, domain.ReasonDisputeLost)
	if errors.Is(err, domain.ErrFinal) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.commitTransition(ctx, tx, row.Subscription, t, causation)
}

func (s *Service) Get(ctx context.Context, merchantID string, id uuid.UUID) (SubscriptionJSON, bool, error) {
	row, err := getSubscription(ctx, s.pool, merchantID, id)
	if errors.Is(err, errNotFound) {
		return SubscriptionJSON{}, false, nil
	}
	if err != nil {
		return SubscriptionJSON{}, false, err
	}
	renewals, err := listRenewals(ctx, s.pool, id)
	if err != nil {
		return SubscriptionJSON{}, false, err
	}
	return subscriptionJSON(row, renewals), true, nil
}

func (s *Service) List(ctx context.Context, merchantID string) ([]SubscriptionJSON, error) {
	rows, err := listSubscriptions(ctx, s.pool, merchantID)
	if err != nil {
		return nil, err
	}
	out := make([]SubscriptionJSON, 0, len(rows))
	for _, r := range rows {
		out = append(out, subscriptionJSON(r, nil))
	}
	return out, nil
}

// lockForChange locks the subscription for a change made outside the scheduler, after its renewal
// task row: the scheduler holds that row while RenewalDue locks the subscription.
func lockForChange(ctx context.Context, tx pgx.Tx, id uuid.UUID) (subscriptionRow, error) {
	if err := scheduler.Lock(ctx, tx, TaskRenewal, id.String()); err != nil {
		return subscriptionRow{}, err
	}
	return lockSubscription(ctx, tx, id)
}

type renewalTask struct {
	Period  int `json:"period"`
	Attempt int `json:"attempt"`
}

func scheduleRenewal(ctx context.Context, tx pgx.Tx, subscriptionID uuid.UUID, due domain.Due) error {
	return scheduler.Schedule(ctx, tx, TaskRenewal, subscriptionID.String(), due.At, renewalTask{Period: due.Period, Attempt: due.Attempt})
}

// RenewalDue is the scheduler handler: it records a pending renewal and asks payments to charge.
func (s *Service) RenewalDue(ctx context.Context, tx pgx.Tx, task scheduler.Task) error {
	var due renewalTask
	if err := json.Unmarshal(task.Payload, &due); err != nil {
		return fmt.Errorf("renewal task payload: %w", err)
	}
	id, err := uuid.Parse(task.Key)
	if err != nil {
		return fmt.Errorf("renewal task key: %w", err)
	}
	row, err := lockSubscription(ctx, tx, id)
	if err != nil {
		return err
	}
	if row.Status.Final() {
		return nil
	}
	renewalID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("renewal id: %w", err)
	}
	if _, err = tx.Exec(ctx, `
		INSERT INTO renewals (subscription_id, period, attempt, renewal_id, status) VALUES ($1, $2, $3, $4, 'pending')`,
		id, due.Period, due.Attempt, renewalID); err != nil {
		return fmt.Errorf("insert renewal: %w", err)
	}
	version, err := saveSubscription(ctx, tx, row.Subscription)
	if err != nil {
		return err
	}
	return emit(ctx, tx, row.Subscription, version, fmt.Sprint("task:", task.ID), domain.Event{
		Type: contracts.TypeRenewalDue,
		Data: contracts.RenewalDue{
			SubscriptionID: id, RenewalID: renewalID, MerchantID: row.MerchantID, CustomerRef: row.CustomerRef,
			CardToken: row.CardToken, Amount: row.Amount, Period: due.Period, Attempt: due.Attempt,
		},
	})
}

var ErrUnknownRenewal = errors.New("unknown renewal")

// ApplyOutcome settles a renewal from a payment event, in the consumer's inbox transaction.
// occurredAt is when payments recorded the outcome: retry delays count from the decline, not from
// whenever this consumer got to it.
func (s *Service) ApplyOutcome(ctx context.Context, tx pgx.Tx, renewalID uuid.UUID, o domain.Outcome, occurredAt time.Time, causation string) error {
	r, err := lockRenewal(ctx, tx, renewalID)
	if errors.Is(err, errNotFound) {
		return fmt.Errorf("%w: %s", ErrUnknownRenewal, renewalID)
	}
	if err != nil {
		return err
	}
	// The renewal row, then the task and the subscription. The scheduler never waits on an
	// existing renewal row (it only inserts new ones), so locking it first cannot close a cycle.
	row, err := lockForChange(ctx, tx, r.SubscriptionID)
	if err != nil {
		return err
	}
	logging.SetCorrelationID(ctx, r.SubscriptionID.String())

	t, err := domain.ApplyOutcome(row.Subscription, r, o, occurredAt, s.retries)
	if errors.Is(err, domain.ErrStaleOutcome) {
		s.renewals.WithLabelValues("stale").Inc()
		return nil
	}
	if err != nil {
		return err
	}
	var category, code *string
	if !o.Captured {
		category, code = &o.Decline.Category, &o.Decline.Code
	}
	if _, err = tx.Exec(ctx, `
		UPDATE renewals SET status = $2, payment_id = $3, decline_category = $4, decline_code = $5, updated_at = now()
		WHERE renewal_id = $1`, renewalID, t.RenewalStatus, o.PaymentID, category, code); err != nil {
		return fmt.Errorf("settle renewal: %w", err)
	}
	switch {
	case o.Captured:
		s.renewals.WithLabelValues("captured").Inc()
	case o.Decline.Category == "soft":
		s.renewals.WithLabelValues("soft_declined").Inc()
	default:
		s.renewals.WithLabelValues("hard_declined").Inc()
	}
	if err = s.countRecovery(ctx, tx, row.Subscription, r, o); err != nil {
		return err
	}
	return s.commitTransition(ctx, tx, row.Subscription, t, causation)
}

// countRecovery feeds the retry-strategy counters: what failed on the first attempt, and what a retry got
// back, labelled with the code of the decline the retry answered.
func (s *Service) countRecovery(ctx context.Context, tx pgx.Tx, sub domain.Subscription, r domain.Renewal, o domain.Outcome) error {
	strategy, currency := string(sub.RetryStrategy), sub.Amount.Currency.Code()
	if r.Attempt == 1 {
		if !o.Captured {
			s.failed.WithLabelValues(strategy, currency).Add(float64(sub.Amount.Minor))
		}
		return nil
	}
	var prevCode string
	if err := tx.QueryRow(ctx, `
		SELECT coalesce(decline_code, '') FROM renewals WHERE subscription_id = $1 AND period = $2 AND attempt = $3`,
		r.SubscriptionID, r.Period, r.Attempt-1).Scan(&prevCode); err != nil {
		return fmt.Errorf("previous attempt: %w", err)
	}
	outcome := "declined"
	if o.Captured {
		outcome = "captured"
		s.recovered.WithLabelValues(strategy, currency).Add(float64(sub.Amount.Minor))
	}
	s.retried.WithLabelValues(strategy, prevCode, outcome).Inc()
	return nil
}

func (s *Service) commitTransition(ctx context.Context, tx pgx.Tx, before domain.Subscription, t domain.Transition, causation string) error {
	if t.Event == nil {
		return nil // an outcome for an ended subscription: renewal settled, nothing else changes
	}
	version, err := saveSubscription(ctx, tx, t.Subscription)
	if err != nil {
		return err
	}
	if before.Status != t.Subscription.Status {
		s.transitions.WithLabelValues(string(before.Status), string(t.Subscription.Status)).Inc()
	}
	switch {
	case t.Due != nil:
		err = scheduleRenewal(ctx, tx, t.Subscription.ID, *t.Due)
	case t.Subscription.Status.Final():
		err = scheduler.Cancel(ctx, tx, TaskRenewal, t.Subscription.ID.String())
	}
	if err != nil {
		return err
	}
	return emit(ctx, tx, t.Subscription, version, causation, *t.Event)
}

func emit(ctx context.Context, tx pgx.Tx, sub domain.Subscription, version int, causation string, e domain.Event) error {
	m, err := contracts.Encode(contracts.Event{
		Topic: contracts.TopicBillingEvents, Type: e.Type, AggregateID: sub.ID, AggregateSeq: version,
		CausationID: causation, OccurredAt: time.Now(), Producer: "billing", Data: e.Data,
	})
	if err != nil {
		return err
	}
	return outbox.Write(ctx, tx, outbox.Message{Topic: m.Topic, Key: m.Key, Payload: m.Payload, Headers: m.Headers})
}
