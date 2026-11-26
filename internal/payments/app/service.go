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

	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/idempotency"
	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
)

type Bank interface {
	Charge(ctx context.Context, attemptID uuid.UUID, cardToken string, amount money.Amount) (bank.ChargeResult, error)
	Refund(ctx context.Context, refundID uuid.UUID, bankRef string, amount money.Amount) (bank.RefundResult, error)
}

type Config struct {
	BankName         string
	Pricing          domain.Pricing
	IdempotencyLease time.Duration
}

type Service struct {
	pool *pgxpool.Pool
	bank Bank
	idem idempotency.Store
	cfg  Config
}

func NewService(pool *pgxpool.Pool, b Bank, cfg Config) *Service {
	return &Service{pool: pool, bank: b, idem: idempotency.Store{Lease: cfg.IdempotencyLease}, cfg: cfg}
}

// Response is what the merchant gets and what the idempotency key replays. Outcome labels metrics
// and is not stored.
type Response struct {
	Status  int
	Body    []byte
	Outcome string
}

// OutcomeReplay marks a response served from the idempotency key instead of new work.
const OutcomeReplay = "replay"

type ChargeRequest struct {
	MerchantID     string
	IdempotencyKey string
	Amount         money.Amount
	CardToken      string
	Description    string
	Initiator      domain.Initiator
	SubscriptionID *uuid.UUID
	RenewalID      *uuid.UUID
}

type RefundRequest struct {
	MerchantID     string
	IdempotencyKey string
	PaymentID      uuid.UUID
	Amount         *money.Amount
	Reason         string
}

func (s *Service) Charge(ctx context.Context, req ChargeRequest) (Response, error) {
	if req.Initiator == "" {
		req.Initiator = domain.InitiatorCustomer
	}
	hash, err := idempotency.Hash(http.MethodPost, "/v1/payments", struct {
		Amount         money.Amount     `json:"amount"`
		CardToken      string           `json:"card_token"`
		Description    string           `json:"description"`
		Initiator      domain.Initiator `json:"initiator"`
		SubscriptionID *uuid.UUID       `json:"subscription_id"`
		RenewalID      *uuid.UUID       `json:"renewal_id"`
	}{req.Amount, req.CardToken, req.Description, req.Initiator, req.SubscriptionID, req.RenewalID})
	if err != nil {
		return Response{}, err
	}
	paymentID, attemptID, err := newIDs()
	if err != nil {
		return Response{}, err
	}
	logging.SetCorrelationID(ctx, paymentID.String())

	var (
		claim   idempotency.Result
		created snapshot
	)
	err = db.InTx(ctx, s.pool, func(tx pgx.Tx) (txErr error) {
		claim, created, txErr = s.createPayment(ctx, tx, req, hash, paymentID, attemptID)
		return txErr
	})
	if err != nil {
		return Response{}, err
	}
	if claim.ResourceID != uuid.Nil {
		logging.SetCorrelationID(ctx, claim.ResourceID.String())
	}
	if resp, settled := settledByClaim(claim); settled {
		return resp, nil
	}
	if claim.Outcome == idempotency.TakenOver {
		if created, err = loadSnapshot(ctx, s.pool, claim.ResourceID); err != nil {
			return Response{}, err
		}
	}
	return s.continueCharge(ctx, req.MerchantID, req.IdempotencyKey, created)
}

func (s *Service) createPayment(ctx context.Context, tx pgx.Tx, req ChargeRequest, hash []byte, paymentID, attemptID uuid.UUID) (idempotency.Result, snapshot, error) {
	claim, err := s.idem.Begin(ctx, tx, req.MerchantID, req.IdempotencyKey, hash, paymentID)
	if err != nil || claim.Outcome != idempotency.Acquired {
		return claim, snapshot{}, err
	}
	events, err := domain.Decide(domain.Payment{}, domain.Create{
		PaymentID: paymentID, AttemptID: attemptID, MerchantID: req.MerchantID, Amount: req.Amount,
		CardToken: req.CardToken, Description: req.Description, Bank: s.cfg.BankName,
		Initiator: req.Initiator, SubscriptionID: req.SubscriptionID, RenewalID: req.RenewalID,
	})
	if err != nil {
		return claim, snapshot{}, err
	}
	appended, err := eventstore.Append(ctx, tx, paymentID, 0, events, metadata(req.MerchantID, paymentID))
	if err != nil {
		return claim, snapshot{}, err
	}
	created := newSnapshot(appended)
	return claim, created, project(ctx, tx, created)
}

// continueCharge is both the normal path after the payment is created and the recovery point for
// a key taken over from a crashed request: the bank is called with the attempt id already stored,
// so a charge the bank already made is returned, not repeated.
func (s *Service) continueCharge(ctx context.Context, merchantID, key string, snap snapshot) (Response, error) {
	p := snap.payment
	if !p.Exists() {
		return Response{}, fmt.Errorf("idempotency key %s points to missing payment", key)
	}
	if p.Attempt.Status != domain.AttemptStatusStarted {
		return s.finish(ctx, merchantID, key, renderCharge(snap))
	}

	work, cancel := s.detached(ctx)
	defer cancel()
	result, err := s.bank.Charge(work, p.Attempt.ID, p.CardToken, p.Amount)
	var cmd domain.Command
	switch {
	case errors.Is(err, bank.ErrOutcomeUnknown):
		cmd = domain.RecordTimeout{}
	case err != nil:
		return Response{}, err
	case result.Approved:
		cmd = domain.RecordApproval{BankRef: result.BankRef, Pricing: s.cfg.Pricing}
	default:
		cmd = domain.RecordDecline{Code: result.DeclineCode}
	}
	return s.record(work, merchantID, key, p.ID, cmd, renderCharge)
}

var errRollback = errors.New("rollback")

func (s *Service) Refund(ctx context.Context, req RefundRequest) (Response, error) {
	logging.SetCorrelationID(ctx, req.PaymentID.String())
	hash, err := idempotency.Hash(http.MethodPost, fmt.Sprintf("/v1/payments/%s/refunds", req.PaymentID), struct {
		Amount *money.Amount `json:"amount"`
		Reason string        `json:"reason"`
	}{req.Amount, req.Reason})
	if err != nil {
		return Response{}, err
	}
	refundID, err := uuid.NewV7()
	if err != nil {
		return Response{}, fmt.Errorf("refund id: %w", err)
	}

	var start refundStart
	// A version conflict means another refund started on this payment at the same moment; the
	// second pass re-decides against it and answers refund_in_progress.
	for range 2 {
		err = db.InTx(ctx, s.pool, func(tx pgx.Tx) (txErr error) {
			start, txErr = s.startRefund(ctx, tx, req, hash, refundID)
			return txErr
		})
		if !errors.Is(err, eventstore.ErrVersionConflict) {
			break
		}
	}
	claim, started, immediate := start.claim, start.started, start.immediate
	switch {
	case errors.Is(err, errRollback):
		return *immediate, nil
	case errors.Is(err, eventstore.ErrVersionConflict):
		return inProgressResponse(), nil
	case err != nil:
		return Response{}, err
	}
	if resp, settled := settledByClaim(claim); settled {
		return resp, nil
	}
	if immediate != nil {
		return *immediate, nil
	}
	if claim.Outcome == idempotency.TakenOver {
		if started, err = loadSnapshot(ctx, s.pool, req.PaymentID); err != nil {
			return Response{}, err
		}
	}
	return s.continueRefund(ctx, req.MerchantID, req.IdempotencyKey, started, claim.ResourceID)
}

type refundStart struct {
	claim   idempotency.Result
	started snapshot
	// immediate is the answer when the refund was refused before reaching the bank.
	immediate *Response
}

func (s *Service) startRefund(ctx context.Context, tx pgx.Tx, req RefundRequest, hash []byte, refundID uuid.UUID) (refundStart, error) {
	var out refundStart
	var err error
	out.claim, err = s.idem.Begin(ctx, tx, req.MerchantID, req.IdempotencyKey, hash, refundID)
	if err != nil || out.claim.Outcome != idempotency.Acquired {
		return out, err
	}
	current, err := loadSnapshot(ctx, tx, req.PaymentID)
	if err != nil {
		return out, err
	}
	if !current.payment.Exists() || current.payment.MerchantID != req.MerchantID {
		resp := ErrorResponse(http.StatusNotFound, "payment_not_found", "payment not found", nil)
		out.immediate = &resp
		return out, s.idem.Complete(ctx, tx, req.MerchantID, req.IdempotencyKey, resp.Status, resp.Body)
	}
	events, err := domain.Decide(current.payment, domain.StartRefund{RefundID: refundID, Amount: req.Amount, Reason: req.Reason})
	if err != nil {
		resp, stored, ok := refundRejection(err, current.payment.Status)
		if !ok {
			return out, err
		}
		out.immediate = &resp
		if !stored {
			return out, errRollback
		}
		return out, s.idem.Complete(ctx, tx, req.MerchantID, req.IdempotencyKey, resp.Status, resp.Body)
	}
	appended, err := eventstore.Append(ctx, tx, req.PaymentID, current.payment.Version, events, metadata(req.MerchantID, req.PaymentID))
	if err != nil {
		return out, err
	}
	out.started = newSnapshot(append(current.records, appended...))
	return out, project(ctx, tx, out.started)
}

func (s *Service) continueRefund(ctx context.Context, merchantID, key string, snap snapshot, refundID uuid.UUID) (Response, error) {
	r, ok := snap.payment.Refund(refundID)
	if !ok {
		return Response{}, fmt.Errorf("idempotency key %s points to missing refund %s", key, refundID)
	}
	render := renderRefund(refundID)
	if r.Status != domain.RefundStatusPending {
		return s.finish(ctx, merchantID, key, render(snap))
	}

	work, cancel := s.detached(ctx)
	defer cancel()
	result, err := s.bank.Refund(work, r.ID, snap.payment.Attempt.BankRef, r.Amount)
	switch {
	case errors.Is(err, bank.ErrOutcomeUnknown):
		// The refund stays pending until stage 3's inquiry learns the outcome.
		return s.finish(work, merchantID, key, render(snap))
	case err != nil:
		return Response{}, err
	}
	return s.record(work, merchantID, key, snap.payment.ID, domain.RecordRefundResult{
		RefundID: r.ID, Completed: result.Completed, BankRef: result.BankRef, FailureCode: result.FailureCode,
	}, render)
}

// record applies a bank result: decide, append, project, outbox and the idempotent response, all
// in one transaction.
func (s *Service) record(ctx context.Context, merchantID, key string, paymentID uuid.UUID, cmd domain.Command, render func(snapshot) Response) (Response, error) {
	for range 2 {
		var resp Response
		err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
			current, err := loadSnapshot(ctx, tx, paymentID)
			if err != nil {
				return err
			}
			events, err := domain.Decide(current.payment, cmd)
			if errors.Is(err, domain.ErrInvalidTransition) {
				// A request that took this key over after our lease expired recorded it first.
				resp = render(current)
				return s.idem.Complete(ctx, tx, merchantID, key, resp.Status, resp.Body)
			}
			if err != nil {
				return err
			}
			appended, err := eventstore.Append(ctx, tx, paymentID, current.payment.Version, events, metadata(merchantID, paymentID))
			if err != nil {
				return err
			}
			next := newSnapshot(append(current.records, appended...))
			if err = project(ctx, tx, next); err != nil {
				return err
			}
			msgs, err := integrationMessages(next.payment, appended)
			if err != nil {
				return err
			}
			if err := outbox.Write(ctx, tx, msgs...); err != nil {
				return err
			}
			resp = render(next)
			return s.idem.Complete(ctx, tx, merchantID, key, resp.Status, resp.Body)
		})
		if errors.Is(err, eventstore.ErrVersionConflict) {
			continue
		}
		return resp, err
	}
	return inProgressResponse(), nil
}

// detached outlives the merchant's request, so hanging up does not cut the bank call or the write
// of its result. It ends with the idempotency lease: after that another request may take the
// key over and finish the work itself.
func (s *Service) detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), s.cfg.IdempotencyLease)
}

func (s *Service) finish(ctx context.Context, merchantID, key string, resp Response) (Response, error) {
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		return s.idem.Complete(ctx, tx, merchantID, key, resp.Status, resp.Body)
	})
	return resp, err
}

func (s *Service) Get(ctx context.Context, merchantID string, id uuid.UUID) (PaymentJSON, bool, error) {
	snap, err := loadSnapshot(ctx, s.pool, id)
	if err != nil {
		return PaymentJSON{}, false, err
	}
	if !snap.payment.Exists() || snap.payment.MerchantID != merchantID {
		return PaymentJSON{}, false, nil
	}
	out := snap.paymentJSON()
	if out.Timeline, err = snap.timeline(); err != nil {
		return PaymentJSON{}, false, err
	}
	return out, true, nil
}

func (s *Service) List(ctx context.Context, merchantID string, before *uuid.UUID, limit int) ([]PaymentSummary, error) {
	return listPayments(ctx, s.pool, merchantID, before, limit)
}

func settledByClaim(claim idempotency.Result) (Response, bool) {
	switch claim.Outcome {
	case idempotency.Replay:
		return Response{Status: claim.ResponseCode, Body: claim.ResponseBody, Outcome: OutcomeReplay}, true
	case idempotency.InProgress:
		return inProgressResponse(), true
	case idempotency.Mismatch:
		resp := ErrorResponse(http.StatusUnprocessableEntity, "idempotency_key_reused",
			"this Idempotency-Key was used with a different request", nil)
		resp.Outcome = "key_reused"
		return resp, true
	default:
		return Response{}, false
	}
}

func inProgressResponse() Response {
	resp := ErrorResponse(http.StatusConflict, "request_in_progress",
		"a request with this Idempotency-Key is still being processed", nil)
	resp.Outcome = "in_progress"
	return resp
}

// refundRejection maps a domain refusal to the API; stored=false for conditions that clear by
// themselves (a pending refund finishes, a processing payment is resolved by stage 3's inquiry),
// so a retry with the same key can succeed later.
func refundRejection(err error, status domain.Status) (resp Response, stored, ok bool) {
	switch {
	case errors.Is(err, domain.ErrRefundInProgress):
		return ErrorResponse(http.StatusConflict, "refund_in_progress", "another refund on this payment is still pending", nil), false, true
	case errors.Is(err, domain.ErrNotRefundable):
		return ErrorResponse(http.StatusConflict, "payment_not_refundable", "payment is not captured", nil), status != domain.StatusProcessing, true
	case errors.Is(err, domain.ErrRefundExceedsCaptured):
		return ErrorResponse(http.StatusUnprocessableEntity, "refund_exceeds_captured", err.Error(), nil), true, true
	case errors.Is(err, money.ErrCurrencyMismatch):
		return ErrorResponse(http.StatusUnprocessableEntity, "currency_mismatch", "refund currency differs from the payment", nil), true, true
	case errors.Is(err, domain.ErrInvalidAmount):
		return ErrorResponse(http.StatusBadRequest, "validation_failed", "invalid refund", map[string]string{"amount.minor": "must be positive"}), true, true
	default:
		return Response{}, false, false
	}
}

func renderCharge(snap snapshot) Response {
	status := http.StatusCreated
	if snap.payment.Status == domain.StatusProcessing {
		status = http.StatusAccepted
	}
	return jsonResponse(status, snap.paymentJSON(), string(snap.payment.Status))
}

func renderRefund(refundID uuid.UUID) func(snapshot) Response {
	return func(snap snapshot) Response {
		r, _ := snap.payment.Refund(refundID)
		status := http.StatusCreated
		if r.Status == domain.RefundStatusPending {
			status = http.StatusAccepted
		}
		return jsonResponse(status, snap.refundJSON(r), "refund_"+string(r.Status))
	}
}

func jsonResponse(status int, v any, outcome string) Response {
	body, err := json.Marshal(v)
	if err != nil {
		// Only plain structs of strings, ints and times reach here.
		panic(fmt.Sprintf("encode response: %v", err))
	}
	return Response{Status: status, Body: body, Outcome: outcome}
}

type apiError struct {
	Error struct {
		Code    string            `json:"code"`
		Message string            `json:"message"`
		Fields  map[string]string `json:"fields,omitempty"`
	} `json:"error"`
}

func ErrorResponse(status int, code, message string, fields map[string]string) Response {
	var e apiError
	e.Error.Code, e.Error.Message, e.Error.Fields = code, message, fields
	return jsonResponse(status, e, code)
}

func metadata(merchantID string, paymentID uuid.UUID) eventstore.Metadata {
	return eventstore.Metadata{CorrelationID: paymentID.String(), MerchantID: merchantID}
}

func newIDs() (uuid.UUID, uuid.UUID, error) {
	a, err := uuid.NewV7()
	if err != nil {
		return uuid.Nil, uuid.Nil, fmt.Errorf("new id: %w", err)
	}
	b, err := uuid.NewV7()
	if err != nil {
		return uuid.Nil, uuid.Nil, fmt.Errorf("new id: %w", err)
	}
	return a, b, nil
}
