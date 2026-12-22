// Package acs is payments' client of the card issuer's 3DS access control server (bank-sim's ACS).
package acs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const (
	StatusPending       = "pending"
	StatusAuthenticated = "authenticated"
	StatusFailed        = "failed"
	StatusExpired       = "expired"
)

type Client struct {
	url  string
	http *http.Client
}

func New(baseURL string, timeout time.Duration) *Client {
	return &Client{url: baseURL, http: httpx.NewClient(timeout)}
}

type challengeBody struct {
	ChallengeID  string    `json:"challenge_id"`
	ChallengeURL string    `json:"challenge_url"`
	Status       string    `json:"status"`
	ExpiresAt    time.Time `json:"expires_at"`
}

// Create asks the ACS to challenge the cardholder. The PAN goes in the body, never in a URL.
func (c *Client) Create(ctx context.Context, cd card.Card, amount money.Amount, merchantID string) (domain.Challenge, error) {
	var out challengeBody
	err := c.do(ctx, http.MethodPost, "/acs/v1/challenges", map[string]any{
		"pan": cd.PAN.Reveal(), "amount": amount, "merchant_id": merchantID,
	}, http.StatusCreated, &out)
	if err != nil {
		return domain.Challenge{}, err
	}
	return domain.Challenge{ID: out.ChallengeID, URL: out.ChallengeURL, ExpiresAt: out.ExpiresAt}, nil
}

func (c *Client) Status(ctx context.Context, challengeID string) (string, error) {
	var out challengeBody
	if err := c.do(ctx, http.MethodGet, "/acs/v1/challenges/"+challengeID, nil, http.StatusOK, &out); err != nil {
		return "", err
	}
	switch out.Status {
	case StatusPending, StatusAuthenticated, StatusFailed, StatusExpired:
		return out.Status, nil
	default:
		return "", fmt.Errorf("acs: unknown challenge status %q", out.Status)
	}
}

// do never puts the request body into an error: it holds the PAN.
func (c *Client) do(ctx context.Context, method, path string, body any, want int, out any) error {
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("acs: encode request")
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.url+path, r)
	if err != nil {
		return fmt.Errorf("acs: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("acs %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != want {
		return fmt.Errorf("acs %s %s: status %d", method, path, resp.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(out); err != nil {
		return fmt.Errorf("acs %s %s: decode: %w", method, path, err)
	}
	return nil
}
