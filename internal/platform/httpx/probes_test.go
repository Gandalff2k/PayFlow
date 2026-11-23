package httpx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReadyz(t *testing.T) {
	failing := Check{Name: "db", Fn: func(context.Context) error { return errors.New("connection refused") }}
	passing := Check{Name: "kafka", Fn: func(context.Context) error { return nil }}

	tests := []struct {
		name       string
		ready      bool
		checks     []Check
		wantStatus int
		wantBody   string
	}{
		{name: "before startup", ready: false, checks: []Check{passing}, wantStatus: http.StatusServiceUnavailable, wantBody: "not_ready"},
		{name: "all checks pass", ready: true, checks: []Check{passing}, wantStatus: http.StatusOK, wantBody: "ready"},
		{name: "a check fails", ready: true, checks: []Check{passing, failing}, wantStatus: http.StatusServiceUnavailable, wantBody: "connection refused"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := NewProbes(tt.checks...)
			p.SetReady(tt.ready)
			rec := httptest.NewRecorder()
			p.Readyz(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
			if rec.Code != tt.wantStatus {
				t.Fatalf("status %d, want %d", rec.Code, tt.wantStatus)
			}
			if !strings.Contains(rec.Body.String(), tt.wantBody) {
				t.Fatalf("body %q does not contain %q", rec.Body.String(), tt.wantBody)
			}
		})
	}
}

func TestHealthzIgnoresReadiness(t *testing.T) {
	p := NewProbes()
	rec := httptest.NewRecorder()
	p.Healthz(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, want 200", rec.Code)
	}
}
