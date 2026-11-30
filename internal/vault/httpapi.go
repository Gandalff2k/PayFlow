package vault

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type HTTPHandler struct {
	svc     *Service
	callers Callers
	log     *slog.Logger

	tokenized   *prometheus.CounterVec
	detokenized *prometheus.CounterVec
	duration    prometheus.Histogram
}

func NewHTTPHandler(svc *Service, callers Callers, log *slog.Logger, reg prometheus.Registerer) *HTTPHandler {
	h := &HTTPHandler{
		svc: svc, callers: callers, log: log,
		tokenized: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vault_tokenize_total", Help: "Tokenize requests by result.",
		}, []string{"result"}),
		detokenized: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vault_detokenize_total", Help: "Detokenize requests by caller and result.",
		}, []string{"caller", "result"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "vault_detokenize_duration_seconds",
			Help:    "Server-side detokenize duration.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .2, .5},
		}),
	}
	reg.MustRegister(h.tokenized, h.detokenized, h.duration)
	return h
}

func (h *HTTPHandler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/cards", h.tokenize)
	mux.HandleFunc("POST /v1/cards/{token}/detokenize", h.detokenize)
}

func (h *HTTPHandler) tokenize(w http.ResponseWriter, r *http.Request) {
	var in NewCard
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		h.tokenized.WithLabelValues("invalid").Inc()
		writeError(w, http.StatusBadRequest, "invalid_json", "body must be a JSON card", nil)
		return
	}
	info, fields, err := h.svc.Tokenize(r.Context(), in)
	switch {
	case err != nil:
		h.tokenized.WithLabelValues("error").Inc()
		h.internal(w, r, err)
	case len(fields) > 0:
		h.tokenized.WithLabelValues("invalid").Inc()
		writeError(w, http.StatusUnprocessableEntity, "validation_failed", "invalid card", fields)
	default:
		h.tokenized.WithLabelValues("ok").Inc()
		writeJSON(w, http.StatusCreated, info)
	}
}

func (h *HTTPHandler) detokenize(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	defer func() { h.duration.Observe(time.Since(start).Seconds()) }()
	secret, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	callerName, known := h.callers.Identify(secret)
	if !ok || !known {
		h.detokenized.WithLabelValues("unknown", "unauthorized").Inc()
		writeError(w, http.StatusUnauthorized, "unauthorized", "a caller key is required", nil)
		return
	}
	token := r.PathValue("token")
	card, found, err := h.svc.Detokenize(r.Context(), token)
	switch {
	case err != nil:
		h.detokenized.WithLabelValues(callerName, "error").Inc()
		h.internal(w, r, err)
	case !found:
		h.detokenized.WithLabelValues(callerName, "not_found").Inc()
		writeError(w, http.StatusNotFound, "card_not_found", "no card with this token", nil)
	default:
		h.detokenized.WithLabelValues(callerName, "ok").Inc()
		h.log.InfoContext(r.Context(), "card detokenized", slog.String("caller", callerName), slog.String("card_token", token))
		writeJSON(w, http.StatusOK, card)
	}
}

func (h *HTTPHandler) internal(w http.ResponseWriter, r *http.Request, err error) {
	h.log.ErrorContext(r.Context(), "request failed", slog.Any("error", err))
	writeError(w, http.StatusInternalServerError, "internal_error", "internal error", nil)
}

func writeError(w http.ResponseWriter, status int, code, message string, fields map[string]string) {
	body := map[string]any{"code": code, "message": message}
	if len(fields) > 0 {
		body["fields"] = fields
	}
	writeJSON(w, status, map[string]any{"error": body})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
