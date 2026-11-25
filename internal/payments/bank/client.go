package bank

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

// ErrOutcomeUnknown covers timeouts, network errors and unexpected responses alike: the bank may
// or may not have acted, so the caller must not treat it as a decline or try a new charge.
var ErrOutcomeUnknown = errors.New("bank outcome unknown")

type ChargeResult struct {
	Approved    bool
	DeclineCode string
	BankRef     string
}

type RefundResult struct {
	Completed   bool
	FailureCode string
	BankRef     string
}

type Client struct {
	baseURL  string
	http     *http.Client
	timeout  time.Duration
	duration *prometheus.HistogramVec
}

func NewClient(baseURL string, timeout time.Duration, reg prometheus.Registerer) *Client {
	c := &Client{
		baseURL: baseURL,
		http:    &http.Client{Timeout: timeout},
		timeout: timeout,
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "bank_call_duration_seconds",
			Help:    "Duration of calls to the bank by operation and result.",
			Buckets: prometheus.DefBuckets,
		}, []string{"operation", "result"}),
	}
	reg.MustRegister(c.duration)
	return c
}

func (c *Client) Charge(ctx context.Context, attemptID uuid.UUID, cardToken string, amount money.Amount) (ChargeResult, error) {
	var resp struct {
		Status      string `json:"status"`
		DeclineCode string `json:"decline_code"`
		BankRef     string `json:"bank_ref"`
	}
	err := c.post(ctx, "charge", "/v1/charges", map[string]any{
		"attempt_id": attemptID, "card_token": cardToken, "amount": amount,
	}, &resp)
	if err != nil {
		return ChargeResult{}, err
	}
	switch resp.Status {
	case "approved":
		return ChargeResult{Approved: true, BankRef: resp.BankRef}, nil
	case "declined":
		return ChargeResult{DeclineCode: resp.DeclineCode}, nil
	default:
		return ChargeResult{}, fmt.Errorf("%w: charge status %q", ErrOutcomeUnknown, resp.Status)
	}
}

func (c *Client) Refund(ctx context.Context, refundID uuid.UUID, bankRef string, amount money.Amount) (RefundResult, error) {
	var resp struct {
		Status      string `json:"status"`
		FailureCode string `json:"failure_code"`
		BankRef     string `json:"bank_ref"`
	}
	err := c.post(ctx, "refund", "/v1/refunds", map[string]any{
		"refund_id": refundID, "bank_ref": bankRef, "amount": amount,
	}, &resp)
	if err != nil {
		return RefundResult{}, err
	}
	switch resp.Status {
	case "completed":
		return RefundResult{Completed: true, BankRef: resp.BankRef}, nil
	case "failed":
		return RefundResult{FailureCode: resp.FailureCode}, nil
	default:
		return RefundResult{}, fmt.Errorf("%w: refund status %q", ErrOutcomeUnknown, resp.Status)
	}
}

func (c *Client) post(ctx context.Context, operation, path string, body, out any) (err error) {
	start := time.Now()
	defer func() {
		result := "ok"
		if err != nil {
			result = "unknown"
		}
		c.duration.WithLabelValues(operation, result).Observe(time.Since(start).Seconds())
	}()

	payload, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode %s: %w", operation, err)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build %s request: %w", operation, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrOutcomeUnknown, operation, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: %s returned %d", ErrOutcomeUnknown, operation, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("%w: decode %s: %w", ErrOutcomeUnknown, operation, err)
	}
	return nil
}
