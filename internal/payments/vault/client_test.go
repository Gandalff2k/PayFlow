package vault_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/payments/card"
	"github.com/Gandalff2k/PayFlow/internal/payments/vault"
)

func TestDetokenizeErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		body   string
		want   error
	}{
		"ok":               {http.StatusOK, `{"pan":"4242424242424242","exp_month":12,"exp_year":2030,"last4":"4242","brand":"visa","fingerprint":"fp"}`, nil},
		"unknown token":    {http.StatusNotFound, `{}`, card.ErrNotFound},
		"key rejected":     {http.StatusUnauthorized, `{}`, card.ErrRejected},
		"vault error":      {http.StatusInternalServerError, `{}`, card.ErrVaultFailed},
		"broken body":      {http.StatusOK, `{"pan":`, card.ErrVaultFailed},
		"200 with no card": {http.StatusOK, `{}`, card.ErrVaultFailed},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/v1/cards/card_x/detokenize" || r.Header.Get("Authorization") != "Bearer k" {
					t.Errorf("request: %s %s %q", r.Method, r.URL.Path, r.Header.Get("Authorization"))
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			c, err := vault.New(srv.URL, "k").Detokenize(t.Context(), "card_x")
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if tc.want == nil && (c.PAN.Reveal() != "4242424242424242" || c.Fingerprint != "fp" || c.Last4 != "4242") {
				t.Fatalf("card = %+v", c)
			}
		})
	}
}

func TestDetokenizeTimeoutIsNeitherRejectedNorFailed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := vault.New(srv.URL, "k").Detokenize(ctx, "card_x")
	if err == nil || errors.Is(err, card.ErrRejected) || errors.Is(err, card.ErrVaultFailed) || errors.Is(err, card.ErrNotFound) {
		t.Fatalf("err = %v", err)
	}
}

// http.Client's error repeats the URL; it must not carry the token into logs or spans.
func TestDetokenizeTransportErrorHidesTheToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer srv.Close()
	for name, tc := range map[string]struct {
		url  string
		want error
	}{
		"timeout": {srv.URL, context.DeadlineExceeded},
		"refused": {"http://127.0.0.1:1", syscall.ECONNREFUSED},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			_, err := vault.New(tc.url, "k").Detokenize(ctx, "card_sekret")
			if !errors.Is(err, tc.want) || strings.Contains(err.Error(), "sekret") {
				t.Fatalf("err = %v, want %v without the token", err, tc.want)
			}
		})
	}
}
