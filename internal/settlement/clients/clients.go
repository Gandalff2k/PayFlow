// Package clients holds settlement's HTTP calls to the banks, the payout rail and the ledger.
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
	"github.com/Gandalff2k/PayFlow/internal/settlement/file"
)

var (
	ErrNotReady     = errors.New("settlement file not ready")
	ErrNothingToPay = errors.New("nothing to pay")
)

type StatusError struct {
	Op     string
	Status int
	Code   string
}

func (e *StatusError) Error() string { return fmt.Sprintf("%s: status %d %s", e.Op, e.Status, e.Code) }

type base struct {
	url  string
	http *http.Client
}

func newBase(baseURL string, timeout time.Duration) base {
	return base{url: baseURL, http: httpx.NewClient(timeout)}
}

func (b base) do(ctx context.Context, op, method, path string, body, out any) error {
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
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := b.http.Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("%s: read: %w", op, err)
	}
	if resp.StatusCode >= 300 {
		return statusError(op, resp.StatusCode, raw)
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("%s: decode: %w", op, err)
		}
	}
	return nil
}

func statusError(op string, status int, raw []byte) *StatusError {
	var e struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(raw, &e)
	return &StatusError{Op: op, Status: status, Code: e.Error.Code}
}

type Bank struct {
	base
	rail base
	// files has no overall timeout: a large file streams for as long as it takes, bounded by the
	// caller's context.
	files *http.Client
}

func NewBank(bankURL, railURL string, timeout time.Duration) Bank {
	return Bank{base: newBase(bankURL, timeout), rail: newBase(railURL, timeout), files: httpx.NewClient(0)}
}

// File opens a period's settlement file. The caller reads the body as a stream and closes it.
func (b Bank) File(ctx context.Context, bank string, period int64) (io.ReadCloser, error) {
	const op = "settlement file"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		b.url+"/banks/"+url.PathEscape(bank)+"/v1/settlement-files/"+strconv.FormatInt(period, 10), nil)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	resp, err := b.files.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	if resp.StatusCode == http.StatusOK {
		return resp.Body, nil
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	e := statusError(op, resp.StatusCode, raw)
	if e.Code == "not_ready" {
		return nil, fmt.Errorf("%s %s/%d: %w", op, bank, period, ErrNotReady)
	}
	return nil, e
}

type PayoutResult struct {
	Status  string `json:"status"`
	RailRef string `json:"rail_ref"`
	Code    string `json:"code"`
}

// Payout asks the rail to pay; the rail is idempotent per payout id.
func (b Bank) Payout(ctx context.Context, payoutID uuid.UUID, merchantID string, amount money.Amount) (PayoutResult, error) {
	var out PayoutResult
	err := b.rail.do(ctx, "payout rail", http.MethodPost, "/v1/payouts",
		map[string]any{"payout_id": payoutID, "merchant_id": merchantID, "amount": amount}, &out)
	if err == nil && out.Status != "paid" && out.Status != "failed" {
		err = fmt.Errorf("payout rail: unknown status %q", out.Status)
	}
	return out, err
}

type Ledger struct{ base }

func NewLedger(baseURL string, timeout time.Duration) Ledger {
	return Ledger{newBase(baseURL, timeout)}
}

type ReceivableItem struct {
	Seq         int64      `json:"seq"`
	Kind        string     `json:"kind"`
	ExternalRef string     `json:"external_ref"`
	PaymentID   *uuid.UUID `json:"payment_id"`
	Currency    string     `json:"currency"`
	AmountMinor int64      `json:"amount_minor"`
	CreatedAt   time.Time  `json:"created_at"`
}

type FeedPage struct {
	Items []ReceivableItem `json:"items"`
	Next  string           `json:"next"`
}

func (l Ledger) ReceivableItems(ctx context.Context, bank, after string, limit int) (FeedPage, error) {
	var out FeedPage
	q := url.Values{"after": {after}, "limit": {strconv.Itoa(limit)}}
	err := l.do(ctx, "ledger receivable items", http.MethodGet, "/v1/banks/"+url.PathEscape(bank)+"/receivable-items?"+q.Encode(), nil, &out)
	return out, err
}

func (l Ledger) Settle(ctx context.Context, fileID, bank string, totals []file.Total) error {
	return l.do(ctx, "ledger settle", http.MethodPost, "/v1/settlements/"+url.PathEscape(fileID),
		map[string]any{"bank": bank, "totals": totals}, nil)
}

type Released struct {
	Released   []uuid.UUID `json:"released"`
	Already    []uuid.UUID `json:"already"`
	Unknown    []uuid.UUID `json:"unknown"`
	NotPending []uuid.UUID `json:"not_pending"`
}

func (l Ledger) Release(ctx context.Context, fileID string, paymentIDs []uuid.UUID) (Released, error) {
	var out Released
	err := l.do(ctx, "ledger release", http.MethodPost, "/v1/settlements/"+url.PathEscape(fileID)+"/releases",
		map[string]any{"payment_ids": paymentIDs}, &out)
	return out, err
}

type Payable struct {
	MerchantID     string `json:"merchant_id"`
	Currency       string `json:"currency"`
	AvailableMinor int64  `json:"available_minor"`
}

func (l Ledger) Payable(ctx context.Context) ([]Payable, error) {
	var out struct {
		Balances []Payable `json:"balances"`
	}
	err := l.do(ctx, "ledger payable balances", http.MethodGet, "/v1/balances?available_above=0", nil, &out)
	return out.Balances, err
}

func (l Ledger) Reserve(ctx context.Context, payoutID uuid.UUID, merchantID string, cur money.Currency) (money.Amount, error) {
	var out struct {
		Amount money.Amount `json:"amount"`
	}
	err := l.do(ctx, "ledger reserve", http.MethodPost, "/v1/payouts/"+payoutID.String()+"/reserve",
		map[string]any{"merchant_id": merchantID, "currency": cur}, &out)
	var se *StatusError
	if errors.As(err, &se) && se.Code == "nothing_to_pay" {
		return money.Amount{}, ErrNothingToPay
	}
	return out.Amount, err
}

func (l Ledger) Complete(ctx context.Context, payoutID uuid.UUID) error {
	return l.do(ctx, "ledger payout complete", http.MethodPost, "/v1/payouts/"+payoutID.String()+"/complete", nil, nil)
}

func (l Ledger) Cancel(ctx context.Context, payoutID uuid.UUID) error {
	return l.do(ctx, "ledger payout cancel", http.MethodPost, "/v1/payouts/"+payoutID.String()+"/cancel", nil, nil)
}
