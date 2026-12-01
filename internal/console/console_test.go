package console

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestProxyForwardsMerchantRoutesButNotInternalOnes(t *testing.T) {
	var reached []string
	upstream := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		reached = append(reached, r.URL.Path)
	}))
	t.Cleanup(upstream.Close)
	routes, err := Routes(Upstreams{"payments": upstream.URL})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	routes(mux)
	console := httptest.NewServer(mux)
	t.Cleanup(console.Close)

	for path, want := range map[string]int{
		"/api/payments/v1/payments/p1":                   http.StatusOK,
		"/api/payments/internal/v1/payments/p1":          http.StatusNotFound,
		"/api/payments/%69nternal/v1/payments/p1":        http.StatusNotFound,
		"/api/payments/v1/../internal/v1/payments/p1":    http.StatusNotFound,
		"/api/payments/v1/payments/internal/v1/whatever": http.StatusOK,
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, console.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s: status %d, want %d", path, resp.StatusCode, want)
		}
	}
	for _, p := range reached {
		if p != "/v1/payments/p1" && p != "/v1/payments/internal/v1/whatever" {
			t.Errorf("upstream reached at %s", p)
		}
	}
}
