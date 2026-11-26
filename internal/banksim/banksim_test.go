package banksim

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

func TestScriptedCard(t *testing.T) {
	mux := http.NewServeMux()
	New(Config{}, prometheus.NewRegistry()).Routes(mux)
	do := func(method, path string, body any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(body)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), method, path, bytes.NewReader(b)))
		return rec
	}
	if rec := do(http.MethodPut, "/v1/test/cards/tok_sub/script", map[string]any{"outcomes": []string{"approved", "insufficient_funds", "approved"}}); rec.Code != http.StatusNoContent {
		t.Fatalf("set script: %d %s", rec.Code, rec.Body)
	}
	charge := func(attempt string) ChargeResponse {
		rec := do(http.MethodPost, "/v1/charges", ChargeRequest{AttemptID: attempt, CardToken: "tok_sub", Amount: money.New(100, money.USD)})
		var resp ChargeResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		return resp
	}
	got := []string{}
	for _, attempt := range []string{"a1", "a1", "a2", "a3", "a4"} { // a1 repeated: same result, no step used
		r := charge(attempt)
		got = append(got, r.Status+"/"+r.DeclineCode)
	}
	want := []string{"approved/", "approved/", "declined/insufficient_funds", "approved/", "approved/"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("outcomes %v, want %v", got, want)
		}
	}
	if rec := do(http.MethodPut, "/v1/test/cards/x/script", map[string]any{"outcomes": []string{"maybe"}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown outcome accepted: %d", rec.Code)
	}
}
