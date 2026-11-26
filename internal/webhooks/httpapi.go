package webhooks

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
)

var merchantIDPattern = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

type API struct {
	Store Store
	Log   *slog.Logger
}

func (a API) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/webhook-endpoints", a.createEndpoint)
	mux.HandleFunc("GET /v1/webhook-endpoints", a.listEndpoints)
	mux.HandleFunc("GET /v1/webhook-deliveries", a.listDeliveries)
}

func (a API) createEndpoint(w http.ResponseWriter, r *http.Request) {
	merchantID, ok := a.merchant(w, r)
	if !ok {
		return
	}
	var body struct {
		URL string `json:"url"`
	}
	err := json.NewDecoder(r.Body).Decode(&body)
	var u *url.URL
	if err == nil {
		u, err = url.Parse(body.URL)
	}
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		writeError(w, http.StatusBadRequest, "validation_failed", map[string]string{"url": "absolute http(s) URL"})
		return
	}
	e, err := a.Store.CreateEndpoint(r.Context(), merchantID, body.URL)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, e)
}

func (a API) listEndpoints(w http.ResponseWriter, r *http.Request) {
	merchantID, ok := a.merchant(w, r)
	if !ok {
		return
	}
	endpoints, err := a.Store.ListEndpoints(r.Context(), merchantID)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"endpoints": endpoints})
}

func (a API) listDeliveries(w http.ResponseWriter, r *http.Request) {
	merchantID, ok := a.merchant(w, r)
	if !ok {
		return
	}
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			writeError(w, http.StatusBadRequest, "validation_failed", map[string]string{"limit": "1 to 200"})
			return
		}
		limit = n
	}
	deliveries, err := a.Store.ListDeliveries(r.Context(), merchantID, limit)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deliveries": deliveries})
}

func (a API) merchant(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := r.Header.Get("X-Merchant-Id")
	if !merchantIDPattern.MatchString(id) {
		writeError(w, http.StatusBadRequest, "validation_failed", map[string]string{"X-Merchant-Id": "required, [a-z0-9_]{1,64}"})
		return "", false
	}
	return id, true
}

func (a API) fail(w http.ResponseWriter, r *http.Request, err error) {
	a.Log.ErrorContext(r.Context(), "request failed", slog.Any("error", err))
	writeError(w, http.StatusInternalServerError, "internal_error", nil)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code string, fields map[string]string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"code": code, "fields": fields}})
}
