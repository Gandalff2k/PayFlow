package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/payments/eventstore"
	"github.com/Gandalff2k/PayFlow/internal/platform/db"
	"github.com/Gandalff2k/PayFlow/internal/platform/idempotency"
	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
	"github.com/Gandalff2k/PayFlow/internal/platform/outbox"
)

// Bank charges with threeDS, the id of a passed 3DS challenge, or "".
type Bank interface {
	Charge(ctx context.Context, attemptID, paymentID uuid.UUID, c card.Card, amount money.Amount, threeDS string) (bank.ChargeResult, error)
	Inquire(ctx context.Context, attemptID uuid.UUID) (bank.InquiryResult, error)
	Reverse(ctx context.Context, attemptID uuid.UUID) error
	Refund(ctx context.Context, refundID uuid.UUID, bankRef string, amount money.Amount) (bank.RefundResult, error)
}

type Config struct {
	Routes           bank.Routes
	Pricing          domain.Pricing
	IdempotencyLease time.Duration
	// PaymentBudget bounds all attempts of one request, counted from the payment's creation.
	PaymentBudget time.Duration
	// InquirySchedule holds the delay before each inquiry after a timeout; when it runs out the
	// attempt is reversed.
	InquirySchedule []time.Duration
	RiskTimeout     time.Duration
	VaultTimeout    time.Duration
	// FailClosed lists merchants whose payments are declined when antifraud does not answer;
	// everyone else's go ahead.
	FailClosed map[string]bool
	// NoFailover lists merchants whose payments stop at the first bank's decline.
	NoFailover map[string]bool
	// ACS creates and reads 3DS challenges; without it a challenge cannot start and the payment
	// is declined authentication_unavailable.
	ACS        Authenticator
	ACSTimeout time.Duration
	// Customers seals customer data; nil gives keys that live as long as the process (tests).
	Customers *Customers
	// SnapshotEvery saves the payment's state each time its version crosses a multiple of it; 0
	// turns snapshots off.
	SnapshotEvery int
	// Guard holds the breakers and bulkheads; nil gives one with breakers off and no caps.
	Guard *Guard
}

// A failover attempt shorter than this would mostly time out, and a timeout cannot fail over.
const minAttemptTime = time.Second

type Service struct {
	pool  *pgxpool.Pool
	banks map[string]Bank
	risk  RiskChecker
	cards card.Resolver
	log   *slog.Logger
	idem  idempotency.Store
	cfg   Config
	now   func() time.Time

	attempts     *prometheus.CounterVec
	failovers    *prometheus.CounterVec
	riskChecks   *prometheus.CounterVec
	riskDuration prometheus.Histogram

	vaultCalls    *prometheus.CounterVec
	vaultDuration prometheus.Histogram

	threeDS         *prometheus.CounterVec
	threeDSDuration prometheus.Histogram

	erasures *prometheus.CounterVec

	loadEvents   prometheus.Histogram
	loadDuration *prometheus.HistogramVec
}

func NewService(pool *pgxpool.Pool, banks map[string]Bank, risk RiskChecker, cards card.Resolver, cfg Config, log *slog.Logger, reg prometheus.Registerer) *Service {
	if cfg.Customers == nil {
		cfg.Customers = ephemeralCustomers()
	}
	if cfg.Guard == nil {
		names := make([]string, 0, len(banks))
		for name := range banks {
			names = append(names, name)
		}
		cfg.Guard = NewGuard(GuardConfig{}, names, prometheus.NewRegistry())
	}
	s := &Service{
		pool: pool, banks: banks, risk: risk, cards: cards, log: log, idem: idempotency.Store{Lease: cfg.IdempotencyLease}, cfg: cfg, now: time.Now,
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payments_attempts_total", Help: "Charge attempts by bank and outcome.",
		}, []string{"bank", "outcome"}),
		failovers: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payments_failovers_total", Help: "Failovers from one bank to the next.",
		}, []string{"from", "to"}),
	}
	s.riskChecks = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payments_risk_checks_total", Help: "Antifraud checks by decision, whether antifraud answered, and fail policy.",
	}, []string{"decision", "result", "policy"})
	s.riskDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "payments_risk_check_duration_seconds", Help: "Antifraud Check duration seen by payments.",
		Buckets: []float64{.001, .0025, .005, .01, .02, .03, .05, .075, .1},
	})
	s.vaultCalls = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payments_vault_calls_total", Help: "Detokenize calls to vault by result.",
	}, []string{"result"})
	s.vaultDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "payments_vault_call_duration_seconds", Help: "Detokenize duration seen by payments.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .2, .5},
	})
	s.threeDS = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payments_3ds_total", Help: "3DS challenges by why they were asked for and how they ended (started, authenticated, failed, abandoned, unavailable).",
	}, []string{"reason", "result"})
	s.threeDSDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "payments_3ds_duration_seconds", Help: "From requires_action to the challenge's result.",
		Buckets: []float64{1, 2, 5, 10, 20, 30, 60, 120, 300, 600},
	})
	s.erasures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payments_customer_erasures_total", Help: "Customer erasures by result.",
	}, []string{"result"})
	s.loadEvents = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "payments_stream_load_events", Help: "Events read per load of a payment for a write.",
		Buckets: []float64{1, 2, 4, 6, 8, 10, 15, 20, 50, 100, 200},
	})
	s.loadDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "payments_stream_load_seconds", Help: "Load of a payment for a write, by whether a snapshot was used.",
		Buckets: []float64{.0002, .0005, .001, .002, .005, .01, .025, .05},
	}, []string{"snapshot"})
	reg.MustRegister(s.attempts, s.failovers, s.riskChecks, s.riskDuration, s.vaultCalls, s.vaultDuration, s.threeDS,
		s.threeDSDuration, s.erasures, s.loadEvents, s.loadDuration)
	return s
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
	Customer       domain.Customer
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
		Customer       domain.Customer  `json:"customer"`
		Initiator      domain.Initiator `json:"initiator"`
		SubscriptionID *uuid.UUID       `json:"subscription_id"`
		RenewalID      *uuid.UUID       `json:"renewal_id"`
	}{req.Amount, req.CardToken, req.Description, req.Customer, req.Initiator, req.SubscriptionID, req.RenewalID})
	if err != nil {
		return Response{}, err
	}
	paymentID, err := uuid.NewV7()
	if err != nil {
		return Response{}, fmt.Errorf("payment id: %w", err)
	}
	logging.SetCorrelationID(ctx, paymentID.String())

	// The key is claimed and committed on its own, before the antifraud call: a request repeated
	// with the same key must not be checked (and counted) a second time.
	var claim idempotency.Result
	err = db.InTx(ctx, s.pool, func(tx pgx.Tx) (txErr error) {
		claim, txErr = s.idem.Begin(ctx, tx, req.MerchantID, req.IdempotencyKey, hash, paymentID)
		return txErr
	})
	if err != nil {
		return Response{}, err
	}
	logging.SetCorrelationID(ctx, claim.ResourceID.String())
	if resp, settled := settledByClaim(claim); settled {
		return resp, nil
	}
	snap, resumed := snapshot{}, false
	if claim.Outcome == idempotency.TakenOver {
		if snap, err = s.load(ctx, s.pool, claim.ResourceID); err != nil {
			return Response{}, err
		}
		resumed = snap.payment.Exists()
	}
	var resolved *card.Card
	if !snap.payment.Exists() {
		// A fresh claim, or a takeover of a request that died before creating the payment: nothing
		// was charged, so check and create now.
		var resp Response
		if snap, resolved, resp, err = s.createPayment(ctx, req, claim.ResourceID); err != nil || resp.Status != 0 {
			return resp, err
		}
	}
	return s.continueCharge(ctx, req.MerchantID, req.IdempotencyKey, snap, resolved, resumed)
}

// createPayment detokenizes the card, asks antifraud, then creates the payment with both answers
// in one transaction. A declined payment is over at once: its response is stored and returned
// (resp.Status != 0). Otherwise the card comes back for the bank call, so vault is asked once.
func (s *Service) createPayment(ctx context.Context, req ChargeRequest, paymentID uuid.UUID) (snapshot, *card.Card, Response, error) {
	if _, ok := s.cfg.Routes.Next(req.Amount.Currency, nil); !ok {
		return snapshot{}, nil, Response{}, fmt.Errorf("no bank route for %s", req.Amount.Currency.Code())
	}
	// "" when every bank of the route is skipped: the payment is declined without a call.
	firstBank, _ := s.nextBank(req.Amount.Currency, nil)
	attemptID, err := uuid.NewV7()
	if err != nil {
		return snapshot{}, nil, Response{}, fmt.Errorf("attempt id: %w", err)
	}
	c, cardDecline, err := s.resolveCard(ctx, req.CardToken)
	if err != nil {
		return snapshot{}, nil, Response{}, err
	}
	var (
		risk      domain.Risk
		challenge *domain.Challenge
	)
	if cardDecline == "" {
		risk = s.assessRisk(ctx, RiskRequest{
			PaymentID: paymentID, MerchantID: req.MerchantID, Amount: req.Amount, CardToken: req.CardToken,
			CardFingerprint: c.Fingerprint, Initiator: req.Initiator, Customer: req.Customer,
		})
	}
	if risk.Decision == domain.RiskChallenge {
		if req.Initiator != domain.InitiatorCustomer {
			// No cardholder to challenge; antifraud should not ask, and a renewal must not stop.
			s.log.WarnContext(ctx, "antifraud asked to challenge a merchant-initiated payment; approving")
			risk.Decision = domain.RiskApprove
		} else {
			challenge = s.newChallenge(ctx, c, req.Amount, req.MerchantID, domain.AuthReasonRisk)
		}
	}
	events, err := domain.Decide(domain.Payment{}, domain.Create{
		PaymentID: paymentID, AttemptID: attemptID, MerchantID: req.MerchantID, Amount: req.Amount,
		CardToken: req.CardToken, Card: domain.CardSummary{Last4: c.Last4, Brand: c.Brand},
		Description: req.Description, Customer: req.Customer, Bank: firstBank, Initiator: req.Initiator,
		SubscriptionID: req.SubscriptionID, RenewalID: req.RenewalID, CardDecline: cardDecline, Risk: risk,
		Challenge: challenge,
	})
	if err != nil {
		return snapshot{}, nil, Response{}, err
	}
	var (
		created snapshot
		resp    Response
	)
	err = db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		if txErr := s.sealCustomer(ctx, tx, events); txErr != nil {
			return txErr
		}
		appended, txErr := eventstore.Append(ctx, tx, paymentID, 0, events, metadata(req.MerchantID, paymentID))
		if txErr != nil {
			return txErr
		}
		created = newSnapshot(appended)
		if _, txErr = project(ctx, tx, created); txErr != nil {
			return txErr
		}
		if txErr = s.syncChecks(ctx, tx, created.payment, appended); txErr != nil {
			return txErr
		}
		msgs, txErr := integrationMessages(created.payment, appended)
		if txErr != nil {
			return txErr
		}
		if txErr = outbox.Write(ctx, tx, msgs...); txErr != nil {
			return txErr
		}
		if created.payment.Status == domain.StatusDeclined || created.payment.Status == domain.StatusRequiresAction {
			resp = renderCharge(created)
			return s.idem.Complete(ctx, tx, req.MerchantID, req.IdempotencyKey, resp.Status, resp.Body)
		}
		return nil
	})
	if errors.Is(err, eventstore.ErrVersionConflict) {
		// Another request that took this key over created the payment first.
		return snapshot{}, nil, inProgressResponse(), nil
	}
	return created, &c, resp, err
}

// continueCharge is both the normal path after the payment is created and the recovery point for
// a key taken over from a crashed request: the bank is called with the attempt id already stored,
// so a charge the bank already made is returned, not repeated. Each failover is committed before
// the next bank is called, so a crash resumes at the attempt in flight. resumed marks that attempt
// as one an earlier holder of the key may already have sent.
func (s *Service) continueCharge(ctx context.Context, merchantID, key string, snap snapshot, resolved *card.Card, resumed bool) (Response, error) {
	if !snap.payment.Exists() {
		return Response{}, fmt.Errorf("idempotency key %s points to missing payment", key)
	}
	work, cancel := s.detached(ctx)
	defer cancel()
	budgetEnd := snap.chargeStart.Add(s.cfg.PaymentBudget)
	for firstCall := true; ; firstCall = false {
		a := snap.payment.Attempt()
		if a.Status != domain.AttemptStatusStarted {
			return s.finish(work, merchantID, key, renderCharge(snap))
		}
		if resolved == nil {
			// Resuming a started attempt (takeover, redelivered renewal). If vault is down the
			// request fails and the recovery worker settles the attempt with the bank.
			c, declineCode, err := s.resolveCard(work, snap.payment.CardToken)
			if err != nil {
				return Response{}, fmt.Errorf("resume attempt %s: %w", a.ID, err)
			}
			if declineCode != "" {
				return Response{}, fmt.Errorf("resume attempt %s: card %s", a.ID, declineCode)
			}
			resolved = &c
		}
		callCtx, callCancel := context.WithCancel(work)
		if !firstCall {
			// The client caps every call at BANK_TIMEOUT; a failover attempt also stops at the
			// end of the budget.
			callCtx, callCancel = context.WithDeadline(work, budgetEnd)
		}
		cmd, err := s.chargeAttempt(callCtx, snap.payment, *resolved, a, budgetEnd, resumed && firstCall)
		callCancel()
		if err != nil {
			return Response{}, err
		}
		var resp Response
		if snap, resp, err = s.record(work, merchantID, key, snap.payment.ID, cmd, renderCharge); err != nil || resp.Status != 0 {
			return resp, err
		}
	}
}

func (s *Service) chargeAttempt(ctx context.Context, p domain.Payment, c card.Card, a domain.Attempt, budgetEnd time.Time, maybeSent bool) (domain.Command, error) {
	b, ok := s.banks[a.Bank]
	if !ok {
		return nil, fmt.Errorf("attempt %s: unknown bank %s", a.ID, a.Bank)
	}
	var (
		result bank.ChargeResult
		err    = errNotCalled
	)
	if done, admitted := s.cfg.Guard.AcquireBank(a.Bank); admitted {
		guarded(done, func() bool {
			result, err = b.Charge(ctx, a.ID, p.ID, c, p.Amount, p.Authenticated())
			return bankFailed(result, err)
		})
	}
	var code string
	switch {
	case maybeSent && (errors.Is(err, errNotCalled) || errors.Is(err, bank.ErrNotSent)):
		// "Not sent" is only true of this call: an earlier one may have charged the card, so only
		// the bank can say how the attempt ended.
		s.attempts.WithLabelValues(a.Bank, "timed_out").Inc()
		return domain.RecordTimeout{AttemptID: a.ID}, nil
	case errors.Is(err, errNotCalled):
		// The breaker opened or the bulkhead filled after the bank was picked: nothing was sent,
		// so this fails over like a bank that refused the connection.
		s.attempts.WithLabelValues(a.Bank, "skipped").Inc()
		code = domain.CodeBankUnreachable
	case errors.Is(err, bank.ErrNotSent):
		s.attempts.WithLabelValues(a.Bank, "unreachable").Inc()
		code = domain.CodeBankUnreachable
	case errors.Is(err, bank.ErrOutcomeUnknown):
		s.attempts.WithLabelValues(a.Bank, "timed_out").Inc()
		return domain.RecordTimeout{AttemptID: a.ID}, nil
	case err != nil:
		return nil, err
	case result.Approved:
		s.attempts.WithLabelValues(a.Bank, "approved").Inc()
		return domain.RecordApproval{AttemptID: a.ID, BankRef: result.BankRef, Pricing: s.cfg.Pricing}, nil
	default:
		s.attempts.WithLabelValues(a.Bank, string(domain.CategorizeDecline(result.DeclineCode))+"_declined").Inc()
		code = result.DeclineCode
	}
	cmd := domain.RecordDecline{AttemptID: a.ID, Code: code}
	if code == domain.CodeAuthenticationRequired && p.Initiator == domain.InitiatorCustomer && p.Authentication == nil {
		cmd.StepUp = s.newChallenge(ctx, c, p.Amount, p.MerchantID, domain.AuthReasonIssuer)
		cmd.StepUpUnavailable = cmd.StepUp == nil
		return cmd, nil
	}
	if !domain.FailsOver(code) || s.cfg.NoFailover[p.MerchantID] || budgetEnd.Sub(s.now()) < minAttemptTime {
		return cmd, nil
	}
	if nextBank, found := s.nextBank(p.Amount.Currency, p.TriedBanks()); found {
		id, idErr := uuid.NewV7()
		if idErr != nil {
			return nil, fmt.Errorf("attempt id: %w", idErr)
		}
		cmd.Next = &domain.NextAttempt{AttemptID: id, Bank: nextBank}
		s.failovers.WithLabelValues(a.Bank, nextBank).Inc()
	}
	return cmd, nil
}

var (
	errRollback  = errors.New("rollback")
	errNotCalled = errors.New("bank not called")
)

// nextBank is the first bank of the currency's route not in tried whose breaker and bulkhead let
// a charge through now. Skipped banks are not tried: no attempt is recorded for them.
func (s *Service) nextBank(currency money.Currency, tried []string) (string, bool) {
	skip := slices.Clone(tried)
	for {
		name, ok := s.cfg.Routes.Next(currency, skip)
		if !ok {
			return "", false
		}
		if !s.cfg.Guard.Skip(name) {
			return name, true
		}
		skip = append(skip, name)
	}
}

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
		if started, err = s.load(ctx, s.pool, req.PaymentID); err != nil {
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
	current, err := s.load(ctx, tx, req.PaymentID)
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
	out.started = current.extend(appended)
	if _, err = project(ctx, tx, out.started); err != nil {
		return out, err
	}
	if err = s.saveSnapshot(ctx, tx, current, out.started); err != nil {
		return out, err
	}
	return out, s.syncChecks(ctx, tx, out.started.payment, appended)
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
	cmd, err := s.refundAttempt(work, snap.payment, r)
	if errors.Is(err, errRefundUnknown) {
		resp := render(snap)
		return resp, db.InTx(work, s.pool, func(tx pgx.Tx) error {
			if moveErr := s.resendLater(work, tx, r.ID, s.cfg.InquirySchedule[0]); moveErr != nil {
				return moveErr
			}
			return s.idem.Complete(work, tx, merchantID, key, resp.Status, resp.Body)
		})
	}
	if err != nil {
		return Response{}, err
	}
	_, resp, err := s.record(work, merchantID, key, snap.payment.ID, cmd, render)
	return resp, err
}

var errRefundUnknown = errors.New("refund outcome unknown")

// refundAttempt sends the refund; errRefundUnknown means it must be sent again with the same id.
func (s *Service) refundAttempt(ctx context.Context, p domain.Payment, r domain.Refund) (domain.Command, error) {
	approved, ok := p.ApprovedAttempt()
	if !ok {
		return nil, fmt.Errorf("refund %s of payment %s without an approved attempt", r.ID, p.ID)
	}
	b, ok := s.banks[approved.Bank]
	if !ok {
		return nil, fmt.Errorf("refund %s: unknown bank %s", r.ID, approved.Bank)
	}
	result, err := b.Refund(ctx, r.ID, approved.BankRef, r.Amount)
	switch {
	case errors.Is(err, bank.ErrOutcomeUnknown), errors.Is(err, bank.ErrNotSent):
		return nil, fmt.Errorf("%w: %w", errRefundUnknown, err)
	case err != nil:
		return nil, err
	}
	return domain.RecordRefundResult{
		RefundID: r.ID, Completed: result.Completed, BankRef: result.BankRef, FailureCode: result.FailureCode,
	}, nil
}

// record applies a bank result in one transaction: applyCommand plus the idempotent response.
// While the payment has an attempt in flight (a failover was just recorded) the request is not
// over, so nothing is stored under the key and resp.Status is 0.
func (s *Service) record(ctx context.Context, merchantID, key string, paymentID uuid.UUID, cmd domain.Command, render func(snapshot) Response) (snapshot, Response, error) {
	for range 2 {
		var (
			next snapshot
			resp Response
		)
		err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
			var err error
			next, err = s.applyCommand(ctx, tx, paymentID, func(domain.Payment) domain.Command { return cmd })
			if errors.Is(err, domain.ErrInvalidTransition) {
				// Another request (one that took this key over after our lease) or the recovery
				// worker recorded it first.
				if next.payment.Attempt().Status == domain.AttemptStatusStarted {
					resp = inProgressResponse()
					return nil
				}
				resp = render(next)
				return s.complete(ctx, tx, merchantID, key, resp)
			}
			if err != nil || next.payment.Attempt().Status == domain.AttemptStatusStarted {
				return err
			}
			resp = render(next)
			return s.complete(ctx, tx, merchantID, key, resp)
		})
		if errors.Is(err, eventstore.ErrVersionConflict) {
			continue
		}
		return next, resp, err
	}
	return snapshot{}, inProgressResponse(), nil
}

// applyCommand is every change to an existing payment: lock its bank checks, decide, append,
// project, keep bank checks in step with the events, write the outbox. The command is built from
// the current state, for callers (the recovery worker) whose command depends on it. On
// ErrInvalidTransition it returns the current snapshot.
func (s *Service) applyCommand(ctx context.Context, tx pgx.Tx, paymentID uuid.UUID, build func(domain.Payment) domain.Command) (snapshot, error) {
	// Check rows first, the order the recovery worker uses, so the two never deadlock.
	if _, err := tx.Exec(ctx, `SELECT 1 FROM bank_checks WHERE payment_id = $1 FOR UPDATE`, paymentID); err != nil {
		return snapshot{}, fmt.Errorf("lock bank checks: %w", err)
	}
	current, err := s.load(ctx, tx, paymentID)
	if err != nil {
		return snapshot{}, err
	}
	events, err := domain.Decide(current.payment, build(current.payment))
	if err != nil || len(events) == 0 {
		return current, err
	}
	appended, err := eventstore.Append(ctx, tx, paymentID, current.payment.Version, events, metadata(current.payment.MerchantID, paymentID))
	if err != nil {
		return snapshot{}, err
	}
	next := current.extend(appended)
	if _, err = project(ctx, tx, next); err != nil {
		return snapshot{}, err
	}
	if err = s.saveSnapshot(ctx, tx, current, next); err != nil {
		return snapshot{}, err
	}
	if err = s.syncChecks(ctx, tx, next.payment, appended); err != nil {
		return snapshot{}, err
	}
	msgs, err := integrationMessages(next.payment, appended)
	if err != nil {
		return snapshot{}, err
	}
	return next, outbox.Write(ctx, tx, msgs...)
}

// detached outlives the merchant's request, so hanging up does not cut the bank call or the write
// of its result. It ends with the idempotency lease: after that another request may take the
// key over and finish the work itself.
func (s *Service) detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), s.cfg.IdempotencyLease)
}

func (s *Service) finish(ctx context.Context, merchantID, key string, resp Response) (Response, error) {
	if key == "" {
		return resp, nil
	}
	err := db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		return s.idem.Complete(ctx, tx, merchantID, key, resp.Status, resp.Body)
	})
	return resp, err
}

// complete stores the response under the request's idempotency key. The charge after a 3DS
// challenge runs outside the request that created the payment, under no key ("").
func (s *Service) complete(ctx context.Context, tx pgx.Tx, merchantID, key string, resp Response) error {
	if key == "" {
		return nil
	}
	return s.idem.Complete(ctx, tx, merchantID, key, resp.Status, resp.Body)
}

// sealCustomer replaces the plaintext customer of PaymentCreated by the sealed one, so the event
// store never holds it in the clear.
func (s *Service) sealCustomer(ctx context.Context, tx pgx.Tx, events []domain.Event) error {
	for i, e := range events {
		created, ok := e.(domain.PaymentCreated)
		if !ok {
			continue
		}
		sealed, err := s.cfg.Customers.seal(ctx, tx, created.MerchantID, created.PaymentID, created.Customer)
		if err != nil {
			return err
		}
		created.Customer, created.CustomerSealed = domain.Customer{}, sealed
		events[i] = created
	}
	return nil
}

// Get is the only read that opens the customer: every other path, and every stored response,
// works without it.
func (s *Service) Get(ctx context.Context, merchantID string, id uuid.UUID) (PaymentJSON, bool, error) {
	snap, err := loadSnapshot(ctx, s.pool, id)
	if err != nil {
		return PaymentJSON{}, false, err
	}
	if !snap.payment.Exists() || snap.payment.MerchantID != merchantID {
		return PaymentJSON{}, false, nil
	}
	if err = s.cfg.Customers.open(ctx, s.pool, &snap.payment); err != nil {
		return PaymentJSON{}, false, err
	}
	out := snap.paymentJSON()
	if out.Timeline, err = snap.timeline(); err != nil {
		return PaymentJSON{}, false, err
	}
	return out, true, nil
}

// GetInternal is for other services (disputes): any merchant's payment, without the timeline.
func (s *Service) GetInternal(ctx context.Context, id uuid.UUID) (PaymentJSON, bool, error) {
	snap, err := loadSnapshot(ctx, s.pool, id)
	if err != nil || !snap.payment.Exists() {
		return PaymentJSON{}, false, err
	}
	return snap.paymentJSON(), true, nil
}

// RecordDispute applies disputes.events to the payment. A payment this service does not have is
// reported as such, so the consumer can skip it.
func (s *Service) RecordDispute(ctx context.Context, paymentID uuid.UUID, cmd domain.RecordDispute) error {
	return db.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		current, err := s.load(ctx, tx, paymentID)
		if err != nil {
			return err
		}
		if !current.payment.Exists() {
			return ErrUnknownPayment
		}
		_, err = s.applyCommand(ctx, tx, paymentID, func(domain.Payment) domain.Command { return cmd })
		return err
	})
}

var ErrUnknownPayment = errors.New("unknown payment")

// List pages a merchant's payments, newest first; bank "" means any bank.
func (s *Service) List(ctx context.Context, merchantID, bank string, before *uuid.UUID, limit int) ([]PaymentSummary, error) {
	return listPayments(ctx, s.pool, merchantID, bank, before, limit)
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
// themselves (a pending refund finishes, a processing payment is resolved by inquiry),
// so a retry with the same key can succeed later.
func refundRejection(err error, status domain.Status) (resp Response, stored, ok bool) {
	switch {
	case errors.Is(err, domain.ErrPaymentDisputed):
		// Not stored: once the dispute is won, a retry with the same key may refund.
		return ErrorResponse(http.StatusConflict, "payment_disputed", "the payment has an open dispute", nil), false, true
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
	if snap.payment.Status == domain.StatusProcessing || snap.payment.Status == domain.StatusRequiresAction {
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
