package bank

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

var (
	// ErrOutcomeUnknown covers timeouts, resets after the request was written and unexpected
	// responses: the bank may or may not have acted, so the caller must not treat it as a decline
	// or try a new charge.
	ErrOutcomeUnknown = errors.New("bank outcome unknown")
	// ErrNotSent means the connection to the bank could not be opened, so nothing reached it.
	ErrNotSent = errors.New("request not sent to the bank")
)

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

type InquiryStatus string

const (
	InquiryApproved InquiryStatus = "approved"
	InquiryDeclined InquiryStatus = "declined"
	InquiryPending  InquiryStatus = "pending"
	InquiryReversed InquiryStatus = "reversed"
	InquiryNotFound InquiryStatus = "not_found"
)

type InquiryResult struct {
	Status      InquiryStatus
	DeclineCode string
	BankRef     string
}

type Client struct {
	name     string
	baseURL  string
	http     *http.Client
	timeout  time.Duration
	duration *prometheus.HistogramVec
}

// NewClients builds one client per bank, sharing one duration histogram labelled by bank.
func NewClients(banks []Endpoint, timeout time.Duration, reg prometheus.Registerer) map[string]*Client {
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bank_call_duration_seconds",
		Help:    "Duration of calls to banks by bank, operation and result.",
		Buckets: prometheus.DefBuckets,
	}, []string{"bank", "operation", "result"})
	reg.MustRegister(duration)
	out := make(map[string]*Client, len(banks))
	for _, b := range banks {
		out[b.Name] = &Client{
			name: b.Name, baseURL: b.URL, timeout: timeout, duration: duration,
			http: httpx.NewClient(timeout),
		}
	}
	return out
}

// paymentID goes as the charge reference, which the bank echoes in chargeback notices.
func (c *Client) Charge(ctx context.Context, attemptID, paymentID uuid.UUID, cd card.Card, amount money.Amount, threeDS string) (ChargeResult, error) {
	var resp struct {
		Status      string `json:"status"`
		DeclineCode string `json:"decline_code"`
		BankRef     string `json:"bank_ref"`
	}
	body := map[string]any{
		"attempt_id": attemptID, "amount": amount, "reference": paymentID,
		"card": map[string]any{"pan": cd.PAN.Reveal(), "exp_month": cd.ExpMonth, "exp_year": cd.ExpYear},
	}
	if threeDS != "" {
		body["three_ds"] = map[string]string{"challenge_id": threeDS}
	}
	err := c.post(ctx, "charge", "/v1/charges", body, &resp)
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

// Inquire asks what became of an attempt. A 404 is an answer (the bank has no record), not an
// error.
func (c *Client) Inquire(ctx context.Context, attemptID uuid.UUID) (InquiryResult, error) {
	var resp struct {
		Status      string `json:"status"`
		DeclineCode string `json:"decline_code"`
		BankRef     string `json:"bank_ref"`
	}
	status, err := c.do(ctx, "inquiry", http.MethodGet, "/v1/charges/"+attemptID.String(), nil, &resp, http.StatusNotFound)
	if err != nil {
		return InquiryResult{}, err
	}
	if status == http.StatusNotFound {
		return InquiryResult{Status: InquiryNotFound}, nil
	}
	switch s := InquiryStatus(resp.Status); s {
	case InquiryApproved, InquiryDeclined, InquiryPending, InquiryReversed:
		return InquiryResult{Status: s, DeclineCode: resp.DeclineCode, BankRef: resp.BankRef}, nil
	default:
		return InquiryResult{}, fmt.Errorf("%w: inquiry status %q", ErrOutcomeUnknown, resp.Status)
	}
}

// Reverse voids the attempt at the bank, including one the bank has not seen yet.
func (c *Client) Reverse(ctx context.Context, attemptID uuid.UUID) error {
	var resp struct {
		Status string `json:"status"`
	}
	if err := c.post(ctx, "reversal", "/v1/reversals", map[string]any{"attempt_id": attemptID}, &resp); err != nil {
		return err
	}
	if resp.Status != "reversed" {
		return fmt.Errorf("%w: reversal status %q", ErrOutcomeUnknown, resp.Status)
	}
	return nil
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

func (c *Client) post(ctx context.Context, operation, path string, body, out any) error {
	_, err := c.do(ctx, operation, http.MethodPost, path, body, out)
	return err
}

// do returns the status code; codes other than 200 and those in accepted are ErrOutcomeUnknown.
func (c *Client) do(ctx context.Context, operation, method, path string, body, out any, accepted ...int) (status int, err error) {
	start := time.Now()
	defer func() {
		result := "ok"
		switch {
		case errors.Is(err, ErrNotSent):
			result = "not_sent"
		case err != nil:
			result = "unknown"
		}
		c.duration.WithLabelValues(c.name, operation, result).Observe(time.Since(start).Seconds())
	}()

	var payload []byte
	if body != nil {
		if payload, err = json.Marshal(body); err != nil {
			return 0, fmt.Errorf("encode %s: %w", operation, err)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(payload))
	if err != nil {
		return 0, fmt.Errorf("build %s request: %w", operation, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		var opErr *net.OpError
		if errors.As(err, &opErr) && opErr.Op == "dial" {
			return 0, fmt.Errorf("%w: %s to %s: %w", ErrNotSent, operation, c.name, err)
		}
		return 0, fmt.Errorf("%w: %s at %s: %w", ErrOutcomeUnknown, operation, c.name, err)
	}
	defer func() { _ = resp.Body.Close() }()
	for _, code := range accepted {
		if resp.StatusCode == code {
			return code, nil
		}
	}
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, fmt.Errorf("%w: %s at %s returned %d", ErrOutcomeUnknown, operation, c.name, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return resp.StatusCode, fmt.Errorf("%w: decode %s: %w", ErrOutcomeUnknown, operation, err)
	}
	return resp.StatusCode, nil
}
