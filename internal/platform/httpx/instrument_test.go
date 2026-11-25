package httpx

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
)

func TestInstrumentLabelsByRoutePattern(t *testing.T) {
	reg := prometheus.NewRegistry()
	mux := http.NewServeMux()
	var hadSlot bool
	mux.HandleFunc("GET /v1/payments/{id}", func(w http.ResponseWriter, r *http.Request) {
		logging.SetCorrelationID(r.Context(), "x")
		hadSlot = logging.CorrelationID(r.Context()) == "x"
		w.WriteHeader(http.StatusNotFound)
	})
	h := Instrument(mux, reg)
	for _, path := range []string{"/v1/payments/a", "/v1/payments/b", "/nope"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	}
	if !hadSlot {
		t.Fatal("handler had no correlation slot")
	}
	count := testutil.CollectAndCount(reg, "http_request_duration_seconds")
	if count != 2 {
		t.Fatalf("%d label sets, want 2 (one route for both ids, one unmatched)", count)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var labels []string
	for _, m := range families[0].GetMetric() {
		var parts []string
		for _, l := range m.GetLabel() {
			parts = append(parts, l.GetName()+"="+l.GetValue())
		}
		labels = append(labels, strings.Join(parts, ","))
	}
	got := strings.Join(labels, "\n")
	for _, s := range []string{"route=GET /v1/payments/{id}", "code=404", "route=unmatched"} {
		if !strings.Contains(got, s) {
			t.Fatalf("missing %s in\n%s", s, got)
		}
	}
}
