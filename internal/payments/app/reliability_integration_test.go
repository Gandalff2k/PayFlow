//go:build integration

package app_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/bank"
	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/card/cardtest"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func chargeOK(t *testing.T, svc *app.Service, req app.ChargeRequest) (app.Response, app.PaymentJSON) {
	t.Helper()
	resp, err := svc.Charge(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	return resp, decode[app.PaymentJSON](t, resp)
}

func TestFailoverOnBankSpecificDecline(t *testing.T) {
	e := setup(t, 0)
	svc := e.service(e.banks, 5*time.Second)
	e.script(t, "tok_fo", "do_not_honor", "approved")

	resp, p := chargeOK(t, svc, charge("fo", 1000, "tok_fo"))
	if resp.Status != http.StatusCreated || p.Status != domain.StatusCaptured || len(p.Attempts) != 2 ||
		p.Attempts[0].Bank != "bank_a" || p.Attempts[0].Status != domain.AttemptStatusDeclined ||
		p.Attempts[1].Bank != "bank_b" || p.Attempts[1].Status != domain.AttemptStatusApproved {
		t.Fatalf("failover: %d %s", resp.Status, resp.Body)
	}
	captured := outboxData[contracts.PaymentCaptured](t, e.pool, p.ID, contracts.TypePaymentCaptured)
	if len(captured) != 1 || captured[0].Bank != "bank_b" || captured[0].Attempts != 2 {
		t.Fatalf("payment.captured: %+v", captured)
	}
	if n := countChecks(t, e.pool); n != 0 {
		t.Fatalf("%d bank checks left after a known outcome", n)
	}
}

func TestNoFailoverOnIssuerOrHardDecline(t *testing.T) {
	e := setup(t, 0)
	svc := e.service(e.banks, 5*time.Second)
	for _, token := range []string{"tok_insufficient_funds", "tok_stolen"} {
		_, p := chargeOK(t, svc, charge(token, 1000, token))
		if p.Status != domain.StatusDeclined || len(p.Attempts) != 1 {
			t.Fatalf("%s: %+v", token, p)
		}
	}
	_, p := chargeOK(t, svc, charge("all-decline", 1000, "tok_do_not_honor"))
	if p.Status != domain.StatusDeclined || len(p.Attempts) != 3 || p.Decline.Bank != "bank_c" {
		t.Fatalf("every bank declines: %+v", p)
	}
	declined := outboxData[contracts.PaymentDeclined](t, e.pool, p.ID, contracts.TypePaymentDeclined)
	if len(declined) != 1 || declined[0].Attempts != 3 {
		t.Fatalf("payment.declined: %+v", declined)
	}
}

func TestDownAndUnreachableBanksFailOver(t *testing.T) {
	e := setup(t, 0)
	e.setMode(t, "bank_a", "down")
	svc := e.service(e.banks, 5*time.Second)
	_, p := chargeOK(t, svc, charge("down", 1000, "tok_ok"))
	if p.Status != domain.StatusCaptured || p.Attempts[0].Decline.Code != "processing_error" || p.Attempts[1].Bank != "bank_b" {
		t.Fatalf("down bank: %+v", p)
	}

	closed := bank.NewClients([]bank.Endpoint{{Name: "bank_a", URL: "http://127.0.0.1:1"}}, bankTimeout, prometheus.NewRegistry())["bank_a"]
	svc = e.service(e.withBank("bank_a", closed), 5*time.Second)
	_, p = chargeOK(t, svc, charge("unreachable", 1000, "tok_ok"))
	if p.Status != domain.StatusCaptured || p.Attempts[0].Decline.Code != domain.CodeBankUnreachable || p.Attempts[1].Bank != "bank_b" {
		t.Fatalf("unreachable bank: %+v", p)
	}
}

// The stage's done criterion: the bank answers after our timeout, the payment ends captured, and
// the card was charged once.
func TestLateApprovalIsCapturedOnce(t *testing.T) {
	e := setup(t, 0)
	svc := e.service(e.banks, 5*time.Second)
	startRecovery(t, svc, 5*time.Second)
	e.script(t, "tok_late", "slow", "approved")

	resp, p := chargeOK(t, svc, charge("late", 1000, "tok_late"))
	if resp.Status != http.StatusAccepted || len(p.Attempts) != 1 || p.Attempts[0].Status != domain.AttemptStatusTimedOut {
		t.Fatalf("timeout: %d %s", resp.Status, resp.Body)
	}
	got := waitForPayment(t, svc, p.ID, domain.StatusCaptured)
	if len(got.Attempts) != 1 || got.Attempts[0].Inquiries == 0 {
		t.Fatalf("captured through inquiry: %+v (the first inquiry should find it pending)", got.Attempts)
	}
	charges := e.cardCharges(t, "tok_late")
	if len(charges) != 1 || charges[0].Bank != "bank_a" || charges[0].Requests != 1 {
		t.Fatalf("bank charges: %+v", charges)
	}
	if n := len(outboxData[contracts.PaymentCaptured](t, e.pool, p.ID, contracts.TypePaymentCaptured)); n != 1 {
		t.Fatalf("%d payment.captured", n)
	}
	if n := countChecks(t, e.pool); n != 0 {
		t.Fatalf("%d bank checks left", n)
	}
}

func TestLostChargeIsReversed(t *testing.T) {
	e := setup(t, 0)
	svc := e.service(e.banks, 5*time.Second)
	startRecovery(t, svc, 5*time.Second)
	e.script(t, "tok_lost", "lost", "approved")

	_, p := chargeOK(t, svc, charge("lost", 1000, "tok_lost"))
	got := waitForPayment(t, svc, p.ID, domain.StatusDeclined)
	a := got.Attempts[0]
	if got.Decline == nil || got.Decline.Code != domain.CodeBankTimeout || got.Decline.Category != domain.DeclineSoft ||
		a.Status != domain.AttemptStatusReversed || a.Inquiries != len(inquiries) || len(got.Attempts) != 1 {
		t.Fatalf("reversed: %+v %+v", got.Decline, got.Attempts)
	}

	// The original request reaches the bank after the reversal: nothing is charged.
	late, err := e.clients["bank_a"].Charge(t.Context(), a.ID, uuid.New(), card.Card{PAN: card.PAN(cardtest.PANFor("tok_lost"))}, usd(1000), "")
	if err != nil || late.Approved || late.DeclineCode != "reversed" {
		t.Fatalf("late original: %+v %v", late, err)
	}
	if declined := outboxData[contracts.PaymentDeclined](t, e.pool, p.ID, contracts.TypePaymentDeclined); len(declined) != 1 || declined[0].Decline.Code != domain.CodeBankTimeout {
		t.Fatalf("payment.declined: %+v", declined)
	}
}

func TestCrashAfterBankCallIsRecoveredByWorker(t *testing.T) {
	e := setup(t, 0)
	lease := 300 * time.Millisecond
	_, err := e.service(e.withBank("bank_a", crashingBank{e.clients["bank_a"]}), lease).Charge(t.Context(), charge("crash", 1000, "tok_ok"))
	if err == nil {
		t.Fatal("want the crash")
	}
	// Nobody retries the request; the crash guard row comes due after the lease.
	svc := e.service(e.banks, lease)
	startRecovery(t, svc, 5*time.Second)
	var id uuid.UUID
	if err := e.pool.QueryRow(t.Context(), `SELECT id FROM payment_view`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	got := waitForPayment(t, svc, id, domain.StatusCaptured)
	if got.Attempts[0].Inquiries != 0 {
		t.Fatalf("the first inquiry finds the approval: %+v", got.Attempts)
	}
	if charges := e.cardCharges(t, "tok_ok"); len(charges) != 1 || charges[0].Requests != 1 {
		t.Fatalf("bank charges: %+v", charges)
	}
}

// blockingBank holds the first inquiry until released, so its claim's lease runs out while the
// call is in flight and another worker takes the row over. pending counts the real inquiries that
// came back pending.
type blockingBank struct {
	*bank.Client
	once    sync.Once
	release chan struct{}
	held    chan struct{}
	mu      sync.Mutex
	pending int
}

func (b *blockingBank) Inquire(ctx context.Context, id uuid.UUID) (bank.InquiryResult, error) {
	first := false
	b.once.Do(func() { first = true })
	if first {
		close(b.held)
		<-b.release
		return bank.InquiryResult{Status: bank.InquiryPending}, nil
	}
	r, err := b.Client.Inquire(ctx, id)
	if err == nil && r.Status == bank.InquiryPending {
		b.mu.Lock()
		b.pending++
		b.mu.Unlock()
	}
	return r, err
}

func inconclusive(t *testing.T, svc *app.Service, id uuid.UUID) int {
	t.Helper()
	got, _, err := svc.Get(t.Context(), "m_test", id)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, entry := range got.Timeline {
		if entry.Type == "InquiryInconclusive" {
			n++
		}
	}
	return n
}

func TestExpiredClaimCannotOverwriteNewerResult(t *testing.T) {
	e := setup(t, 0)
	e.script(t, "tok_late", "slow")
	blocking := &blockingBank{Client: e.clients["bank_a"], release: make(chan struct{}), held: make(chan struct{})}
	svc := e.service(e.withBank("bank_a", blocking), 5*time.Second)
	_, p := chargeOK(t, svc, charge("late", 1000, "tok_late"))

	startRecovery(t, svc, 150*time.Millisecond)
	<-blocking.held
	startRecovery(t, svc, 150*time.Millisecond)
	deadline := time.Now().Add(5 * time.Second)
	for inconclusive(t, svc, p.ID) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the second worker never recorded an inquiry")
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(blocking.release) // the stale worker now tries to record its own "pending"
	waitForPayment(t, svc, p.ID, domain.StatusCaptured)

	blocking.mu.Lock()
	pending := blocking.pending
	blocking.mu.Unlock()
	if got := inconclusive(t, svc, p.ID); got != pending {
		t.Fatalf("%d inconclusive inquiries recorded, %d real pending answers: the stale claim wrote one", got, pending)
	}
}

// lostRefundAnswer makes the bank do the first refund and lose its answer.
type lostRefundAnswer struct {
	*bank.Client
	once sync.Once
}

func (b *lostRefundAnswer) Refund(ctx context.Context, id uuid.UUID, ref string, amount money.Amount) (bank.RefundResult, error) {
	result, err := b.Client.Refund(ctx, id, ref, amount)
	lost := false
	b.once.Do(func() { lost = true })
	if lost {
		return bank.RefundResult{}, bank.ErrOutcomeUnknown
	}
	return result, err
}

func TestRefundWithLostAnswerIsResent(t *testing.T) {
	e := setup(t, 0)
	svc := e.service(e.withBank("bank_a", &lostRefundAnswer{Client: e.clients["bank_a"]}), 5*time.Second)
	_, p := chargeOK(t, svc, charge("pay", 1000, "tok_ok"))
	resp, err := svc.Refund(t.Context(), app.RefundRequest{MerchantID: "m_test", IdempotencyKey: "r", PaymentID: p.ID})
	if err != nil {
		t.Fatal(err)
	}
	if r := decode[app.RefundJSON](t, resp); resp.Status != http.StatusAccepted || r.Status != domain.RefundStatusPending {
		t.Fatalf("lost answer: %d %s", resp.Status, resp.Body)
	}
	startRecovery(t, svc, 5*time.Second)
	got := waitForPayment(t, svc, p.ID, domain.StatusRefunded)
	if got.Refunds[0].Status != domain.RefundStatusCompleted {
		t.Fatalf("refund: %+v", got.Refunds)
	}
	if n := len(outboxData[contracts.PaymentRefunded](t, e.pool, p.ID, contracts.TypePaymentRefunded)); n != 1 {
		t.Fatalf("%d payment.refunded, want 1", n)
	}
}

// diesBeforeCall is a process killed after tx 1, before the bank call.
type diesBeforeCall struct{ *bank.Client }

func (diesBeforeCall) Charge(context.Context, uuid.UUID, uuid.UUID, card.Card, money.Amount, string) (bank.ChargeResult, error) {
	return bank.ChargeResult{}, errCrash
}

func TestCrashBeforeBankCallEndsReversed(t *testing.T) {
	e := setup(t, 0)
	lease := 300 * time.Millisecond
	req := charge("crash-before", 1000, "tok_ok")
	if _, err := e.service(e.withBank("bank_a", diesBeforeCall{e.clients["bank_a"]}), lease).Charge(t.Context(), req); !errors.Is(err, errCrash) {
		t.Fatalf("want the crash, got %v", err)
	}
	// Nobody retries; the crash guard comes due after the lease, the bank has no record of the
	// attempt, and the inquiries running out end in a reversal.
	svc := e.service(e.banks, lease)
	startRecovery(t, svc, 5*time.Second)
	var id uuid.UUID
	if err := e.pool.QueryRow(t.Context(), `SELECT id FROM payment_view`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	got := waitForPayment(t, svc, id, domain.StatusDeclined)
	if got.Decline == nil || got.Decline.Code != domain.CodeBankTimeout || len(got.Attempts) != 1 ||
		got.Attempts[0].Status != domain.AttemptStatusReversed || got.Attempts[0].Inquiries == 0 {
		t.Fatalf("crashed before the call: %+v %+v", got.Decline, got.Attempts)
	}
	if charges := e.cardCharges(t, "tok_ok"); len(charges) != 0 {
		t.Fatalf("the card was charged: %+v", charges)
	}
	if n := countChecks(t, e.pool); n != 0 {
		t.Fatalf("%d bank checks left", n)
	}
	// The merchant's retry with the same key takes the key over and gets the final answer.
	resp, err := svc.Charge(t.Context(), req)
	if err != nil || resp.Status != http.StatusCreated || decode[app.PaymentJSON](t, resp).Status != domain.StatusDeclined {
		t.Fatalf("retry after the reversal: %d %s %v", resp.Status, resp.Body, err)
	}
}

// The budget counts from the payment's creation: a failover starts only while at least a second
// of it is left.
func TestFailoverNeedsASecondOfBudget(t *testing.T) {
	e := setup(t, 300*time.Millisecond) // the first decline comes back after ~0.3 s
	for _, tc := range []struct {
		budget   time.Duration
		attempts int
		status   domain.Status
	}{
		{2 * time.Second, 2, domain.StatusCaptured},         // ~1.7 s left: fails over
		{1200 * time.Millisecond, 1, domain.StatusDeclined}, // ~0.9 s left: declined on bank_a
	} {
		token := fmt.Sprint("tok_budget_", tc.budget.Milliseconds())
		e.script(t, token, "do_not_honor", "approved")
		svc := e.serviceWithBudget(e.banks, 5*time.Second, tc.budget)
		_, p := chargeOK(t, svc, charge(token, 1000, token))
		if p.Status != tc.status || len(p.Attempts) != tc.attempts {
			t.Fatalf("budget %s: %s with %d attempts, want %s with %d", tc.budget, p.Status, len(p.Attempts), tc.status, tc.attempts)
		}
	}
}

// reverseFailsOnce makes the first reversal fail, as a bank that is briefly down would.
type reverseFailsOnce struct {
	*bank.Client
	once   sync.Once
	failed chan struct{}
}

func (b *reverseFailsOnce) Reverse(ctx context.Context, id uuid.UUID) error {
	first := false
	b.once.Do(func() { first = true })
	if first {
		close(b.failed)
		return fmt.Errorf("%w: injected", bank.ErrOutcomeUnknown)
	}
	return b.Client.Reverse(ctx, id)
}

// The reversal's retry backoff starts at a second however many inquiries came before it.
func TestReversalRetryBackoffStartsAtASecond(t *testing.T) {
	e := setup(t, 0)
	flaky := &reverseFailsOnce{Client: e.clients["bank_a"], failed: make(chan struct{})}
	svc := e.service(e.withBank("bank_a", flaky), 5*time.Second)
	startRecovery(t, svc, 5*time.Second)
	e.script(t, "tok_lost_retry", "lost")
	_, p := chargeOK(t, svc, charge("lost-retry", 1000, "tok_lost_retry"))

	select {
	case <-flaky.failed:
	case <-time.After(10 * time.Second):
		t.Fatal("the reversal was never sent")
	}
	failedAt := time.Now()
	waitForPayment(t, svc, p.ID, domain.StatusDeclined)
	if waited := time.Since(failedAt); waited > 2500*time.Millisecond {
		t.Fatalf("the retried reversal came %s after the failure, want about 1s", waited)
	}
}

func TestCheckForAnUnconfiguredBankIsParked(t *testing.T) {
	e := setup(t, 0)
	lease := 200 * time.Millisecond
	withoutA := maps.Clone(e.banks)
	delete(withoutA, "bank_a")
	svc := e.service(withoutA, lease)
	if _, err := svc.Charge(t.Context(), charge("no-bank", 1000, "tok_ok")); err == nil {
		t.Fatal("charging through a bank that is not configured must fail")
	}
	startRecovery(t, svc, lease)
	deadline := time.Now().Add(5 * time.Second)
	for {
		var parked bool
		if err := e.pool.QueryRow(t.Context(), `SELECT due_at = 'infinity' FROM bank_checks`).Scan(&parked); err != nil {
			t.Fatal(err)
		}
		if parked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the check was never parked")
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(3 * lease)
	var claims int
	if err := e.pool.QueryRow(t.Context(), `SELECT claims FROM bank_checks`).Scan(&claims); err != nil || claims != 1 {
		t.Fatalf("a parked check was claimed again: %d claims %v", claims, err)
	}
}
