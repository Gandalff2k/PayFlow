package trafficgen

import (
	"encoding/json"
	"errors"
	"net/http"
)

func (r *Runner) Routes(mux *http.ServeMux) {
	// The answer key: which payments were fraud. Only the rule report reads it, never antifraud.
	mux.HandleFunc("GET /v1/labels", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"labels": r.Labels()})
	})
	mux.HandleFunc("GET /v1/scenarios", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"scenarios": r.Scenarios()})
	})
	mux.HandleFunc("PUT /v1/scenarios/{name}", func(w http.ResponseWriter, req *http.Request) {
		var body struct {
			Rate *float64 `json:"rate"`
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body.Rate == nil || *body.Rate < 0 || *body.Rate > 500 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "rate must be 0..500 payments per second"})
			return
		}
		// The scenario outlives this request: it runs in the runner's context, not the request's.
		switch err := r.SetRate(req.PathValue("name"), *body.Rate); { //nolint:contextcheck // see above
		case errors.Is(err, ErrUnknownScenario):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown scenario"})
		case err != nil:
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		default:
			writeJSON(w, http.StatusOK, map[string]any{"scenarios": r.Scenarios()})
		}
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
