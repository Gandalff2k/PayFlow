package httpapi

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/disputes/app"
	"github.com/Gandalff2k/PayFlow/internal/disputes/domain"
)

var merchantIDPattern = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

type Handler struct {
	svc      *app.Service
	log      *slog.Logger
	requests *prometheus.CounterVec
}

func New(svc *app.Service, log *slog.Logger, reg prometheus.Registerer) *Handler {
	h := &Handler{svc: svc, log: log, requests: prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "disputes_requests_total", Help: "Merchant API requests by endpoint and outcome.",
	}, []string{"endpoint", "outcome"})}
	reg.MustRegister(h.requests)
	return h
}

func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/disputes", h.list)
	mux.HandleFunc("GET /v1/disputes/{id}", h.get)
	mux.HandleFunc("POST /v1/disputes/{id}/respond", h.respond)
}

// merchant reads X-Merchant-Id. Without it the GET endpoints give the console's ops view of
// every dispute; respond always needs it.
func merchant(r *http.Request) (string, bool) {
	id := r.Header.Get("X-Merchant-Id")
	return id, id == "" || merchantIDPattern.MatchString(id)
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	const endpoint = "list_disputes"
	merchantID, ok := merchant(r)
	f := app.Filter{MerchantID: merchantID, Status: r.URL.Query().Get("status"), Limit: 50}
	if v := r.URL.Query().Get("payment_id"); v != "" {
		id, err := uuid.Parse(v)
		ok = ok && err == nil
		f.PaymentID = &id
	}
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		ok = ok && err == nil && n >= 1 && n <= 200
		f.Limit = n
	}
	if !ok {
		h.error(w, endpoint, http.StatusBadRequest, "validation_failed", "X-Merchant-Id, payment_id or limit is invalid")
		return
	}
	out, err := h.svc.List(r.Context(), f)
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.json(w, endpoint, http.StatusOK, map[string]any{"disputes": out})
}

func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
	const endpoint = "get_dispute"
	merchantID, ok := merchant(r)
	id, err := uuid.Parse(r.PathValue("id"))
	if !ok || err != nil {
		h.error(w, endpoint, http.StatusNotFound, "dispute_not_found", "dispute not found")
		return
	}
	d, found, err := h.svc.Get(r.Context(), merchantID, id)
	switch {
	case err != nil:
		h.fail(w, r, endpoint, err)
	case !found:
		h.error(w, endpoint, http.StatusNotFound, "dispute_not_found", "dispute not found")
	default:
		h.json(w, endpoint, http.StatusOK, d)
	}
}

func (h *Handler) respond(w http.ResponseWriter, r *http.Request) {
	const endpoint = "respond"
	merchantID, ok := merchant(r)
	id, err := uuid.Parse(r.PathValue("id"))
	if !ok || merchantID == "" || err != nil {
		h.error(w, endpoint, http.StatusNotFound, "dispute_not_found", "dispute not found")
		return
	}
	var body struct {
		Action   string           `json:"action"`
		Evidence *domain.Evidence `json:"evidence"`
	}
	if decodeErr := json.NewDecoder(r.Body).Decode(&body); decodeErr != nil {
		h.error(w, endpoint, http.StatusBadRequest, "validation_failed", "invalid JSON")
		return
	}
	d, err := h.svc.Respond(r.Context(), merchantID, id, body.Action, body.Evidence)
	switch {
	case err == nil:
		h.json(w, endpoint, http.StatusOK, d)
	case errors.Is(err, app.ErrNotFound):
		h.error(w, endpoint, http.StatusNotFound, "dispute_not_found", "dispute not found")
	case errors.Is(err, domain.ErrNotOpen):
		h.error(w, endpoint, http.StatusConflict, "dispute_not_open", "the dispute is not waiting for a response")
	case errors.Is(err, domain.ErrUnknownAction), errors.Is(err, domain.ErrEvidenceRequired):
		h.error(w, endpoint, http.StatusUnprocessableEntity, "validation_failed", err.Error())
	default:
		h.fail(w, r, endpoint, err)
	}
}

func (h *Handler) error(w http.ResponseWriter, endpoint string, status int, code, message string) {
	h.json(w, endpoint, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func (h *Handler) fail(w http.ResponseWriter, r *http.Request, endpoint string, err error) {
	h.log.ErrorContext(r.Context(), "request failed", slog.String("endpoint", endpoint), slog.Any("error", err))
	h.error(w, endpoint, http.StatusInternalServerError, "internal_error", "internal error")
}

func (h *Handler) json(w http.ResponseWriter, endpoint string, status int, v any) {
	outcome := "ok"
	if status >= 400 {
		outcome = strconv.Itoa(status)
	}
	h.requests.WithLabelValues(endpoint, outcome).Inc()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
