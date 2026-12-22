// Package clients holds the saga's HTTP calls to payments, billing, ledger and the banks.
package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

var (
	ErrNotFound = errors.New("not found")
	// ErrTooLate: the bank closed the case before our answer; its notice says how.
	ErrTooLate = errors.New("bank closed the case")
)

type StatusError struct {
	Op     string
	Status int
	Code   string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s: status %d %s", e.Op, e.Status, e.Code)
}

type base struct {
	url  string
	http *http.Client
}

func newBase(baseURL string, timeout time.Duration) base {
	return base{url: baseURL, http: httpx.NewClient(timeout)}
}

// do sends body as JSON (if any) and decodes a 2xx answer into out. A 404 is ErrNotFound; any
// other status is a *StatusError with the error code from the body.
func (b base) do(ctx context.Context, op, method, path string, header http.Header, body, out any) error {
	var r io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("%s: encode: %w", op, err)
		}
		r = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, b.url+path, r)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	for k, v := range header {
		req.Header[k] = v
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := b.http.Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("%s: read: %w", op, err)
	}
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return fmt.Errorf("%s: %w", op, ErrNotFound)
	case resp.StatusCode >= 300:
		var e struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		_ = json.Unmarshal(raw, &e)
		return &StatusError{Op: op, Status: resp.StatusCode, Code: e.Error.Code}
	case out == nil:
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%s: decode: %w", op, err)
	}
	return nil
}

type Payment struct {
	MerchantID     string
	SubscriptionID *uuid.UUID
	// Snapshot is the payment as evidence, without customer details (P23).
	Snapshot json.RawMessage
}

type Payments struct{ base }

func NewPayments(baseURL string, timeout time.Duration) Payments {
	return Payments{newBase(baseURL, timeout)}
}

func (c Payments) Get(ctx context.Context, id uuid.UUID) (Payment, error) {
	var view map[string]json.RawMessage
	if err := c.do(ctx, "get payment", http.MethodGet, "/internal/v1/payments/"+id.String(), nil, nil, &view); err != nil {
		return Payment{}, err
	}
	var p Payment
	if err := json.Unmarshal(view["merchant_id"], &p.MerchantID); err != nil || p.MerchantID == "" {
		return Payment{}, fmt.Errorf("get payment: no merchant_id")
	}
	if raw, ok := view["subscription_id"]; ok {
		if err := json.Unmarshal(raw, &p.SubscriptionID); err != nil {
			return Payment{}, fmt.Errorf("get payment: subscription_id: %w", err)
		}
	}
	delete(view, "customer")
	delete(view, "timeline")
	snapshot, err := json.Marshal(view)
	if err != nil {
		return Payment{}, fmt.Errorf("get payment: snapshot: %w", err)
	}
	p.Snapshot = snapshot
	return p, nil
}

type Billing struct{ base }

func NewBilling(baseURL string, timeout time.Duration) Billing {
	return Billing{newBase(baseURL, timeout)}
}

func (c Billing) Subscription(ctx context.Context, merchantID string, id uuid.UUID) (json.RawMessage, error) {
	var out json.RawMessage
	err := c.do(ctx, "get subscription", http.MethodGet, "/v1/subscriptions/"+id.String(),
		http.Header{"X-Merchant-Id": {merchantID}}, nil, &out)
	return out, err
}

type Ledger struct{ base }

func NewLedger(baseURL string, timeout time.Duration) Ledger {
	return Ledger{newBase(baseURL, timeout)}
}

func (c Ledger) Freeze(ctx context.Context, disputeID, paymentID uuid.UUID, merchantID string, amount money.Amount) error {
	return c.do(ctx, "ledger freeze", http.MethodPost, "/v1/disputes/"+disputeID.String()+"/freeze", nil,
		map[string]any{"payment_id": paymentID, "merchant_id": merchantID, "amount": amount}, nil)
}

func (c Ledger) Release(ctx context.Context, disputeID uuid.UUID) error {
	return c.do(ctx, "ledger release", http.MethodPost, "/v1/disputes/"+disputeID.String()+"/release", nil, nil, nil)
}

func (c Ledger) Debit(ctx context.Context, disputeID uuid.UUID, bank, caseID string, fee money.Amount) error {
	return c.do(ctx, "ledger debit", http.MethodPost, "/v1/disputes/"+disputeID.String()+"/debit", nil,
		map[string]any{"bank": bank, "case_id": caseID, "fee": fee}, nil)
}

type Notice struct {
	Seq       int           `json:"seq"`
	Type      string        `json:"type"`
	CaseID    string        `json:"case_id"`
	AttemptID string        `json:"attempt_id,omitempty"`
	Reference string        `json:"reference,omitempty"`
	Amount    *money.Amount `json:"amount,omitempty"`
	Reason    string        `json:"reason,omitempty"`
	RespondBy *time.Time    `json:"respond_by,omitempty"`
	Outcome   string        `json:"outcome,omitempty"`
}

type Feed struct {
	Epoch   string   `json:"epoch"`
	Notices []Notice `json:"notices"`
}

type Bank struct{ base }

func NewBank(baseURL string, timeout time.Duration) Bank {
	return Bank{newBase(baseURL, timeout)}
}

func (c Bank) Notices(ctx context.Context, bank string, after, limit int) (Feed, error) {
	q := url.Values{"after": {strconv.Itoa(after)}, "limit": {strconv.Itoa(limit)}}
	var f Feed
	err := c.do(ctx, "bank notices", http.MethodGet, "/banks/"+url.PathEscape(bank)+"/v1/disputes/notices?"+q.Encode(), nil, nil, &f)
	return f, err
}

func (c Bank) Respond(ctx context.Context, bank, caseID, action string, evidence any) error {
	err := c.do(ctx, "bank respond", http.MethodPost, "/banks/"+url.PathEscape(bank)+"/v1/disputes/"+url.PathEscape(caseID)+"/response", nil,
		map[string]any{"action": action, "evidence": evidence}, nil)
	var se *StatusError
	if errors.As(err, &se) && se.Status == http.StatusConflict && se.Code == "too_late" {
		return ErrTooLate
	}
	return err
}
