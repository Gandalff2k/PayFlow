// Package vault is payments' HTTP client for vault's detokenize.
package vault

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/platform/httpx"
)

type Client struct {
	baseURL string
	apiKey  string
	http    *http.Client
}

// New takes no timeout: every call runs under the caller's deadline (VAULT_TIMEOUT).
func New(baseURL, apiKey string) *Client {
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), apiKey: apiKey, http: httpx.NewClient(0)}
}

// Detokenize never puts the response body into an error: it holds the PAN.
func (c *Client) Detokenize(ctx context.Context, token string) (card.Card, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/cards/"+url.PathEscape(token)+"/detokenize", nil)
	if err != nil {
		return card.Card{}, fmt.Errorf("detokenize request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	resp, err := c.http.Do(req)
	if err != nil {
		// url.Error repeats the URL, and with it the token.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return card.Card{}, fmt.Errorf("detokenize: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return card.Card{}, card.ErrNotFound
	case http.StatusUnauthorized:
		return card.Card{}, card.ErrRejected
	default:
		return card.Card{}, fmt.Errorf("%w: status %d", card.ErrVaultFailed, resp.StatusCode)
	}
	var body struct {
		PAN         string `json:"pan"`
		ExpMonth    int    `json:"exp_month"`
		ExpYear     int    `json:"exp_year"`
		Last4       string `json:"last4"`
		Brand       string `json:"brand"`
		Fingerprint string `json:"fingerprint"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || body.PAN == "" {
		return card.Card{}, fmt.Errorf("%w: undecodable response", card.ErrVaultFailed)
	}
	return card.Card{
		PAN: card.PAN(body.PAN), ExpMonth: body.ExpMonth, ExpYear: body.ExpYear, Last4: body.Last4,
		Brand: body.Brand, Fingerprint: body.Fingerprint,
	}, nil
}
