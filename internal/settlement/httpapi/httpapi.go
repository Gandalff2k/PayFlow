package httpapi

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/settlement/app"
)

var merchantIDPattern = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

type Handler struct {
	svc      *app.Service
	log      *slog.Logger
	requests *prometheus.CounterVec
}

func New(svc *app.Service, log *slog.Logger, reg prometheus.Registerer) *Handler {
	h := &Handler{svc: svc, log: log, requests: prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "settlement_requests_total", Help: "Settlement API requests by endpoint and outcome.",
	}, []string{"endpoint", "outcome"})}
	reg.MustRegister(h.requests)
	return h
}

// Files and discrepancies are the platform's own and have no merchant view. Payouts are listed
// for the merchant in X-Merchant-Id, or for every merchant (the console's ops view) without it.
func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/files", h.files)
	mux.HandleFunc("GET /v1/files/{id}/discrepancies", h.fileDiscrepancies)
	mux.HandleFunc("GET /v1/discrepancies", h.discrepancies)
	mux.HandleFunc("GET /v1/payouts", h.payouts)
	mux.HandleFunc("POST /v1/files/fetch", h.fetch)
	mux.HandleFunc("POST /v1/payout-runs", h.runPayouts)
}

func limit(r *http.Request, def int) (int, bool) {
	v := r.URL.Query().Get("limit")
	if v == "" {
		return def, true
	}
	n, err := strconv.Atoi(v)
	return n, err == nil && n >= 1 && n <= 500
}

func (h *Handler) files(w http.ResponseWriter, r *http.Request) {
	const endpoint = "list_files"
	n, ok := limit(r, 50)
	if !ok {
		h.error(w, endpoint, http.StatusBadRequest, "validation_failed")
		return
	}
	out, err := h.svc.Files(r.Context(), r.URL.Query().Get("bank"), n)
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.json(w, endpoint, http.StatusOK, map[string]any{"files": out})
}

func (h *Handler) fileDiscrepancies(w http.ResponseWriter, r *http.Request) {
	h.listDiscrepancies(w, r, "file_discrepancies", app.DiscrepancyFilter{FileID: r.PathValue("id"), Limit: 500})
}

func (h *Handler) discrepancies(w http.ResponseWriter, r *http.Request) {
	const endpoint = "list_discrepancies"
	n, ok := limit(r, 100)
	status := r.URL.Query().Get("status")
	if !ok || (status != "" && status != "open" && status != "auto_resolved") {
		h.error(w, endpoint, http.StatusBadRequest, "validation_failed")
		return
	}
	h.listDiscrepancies(w, r, endpoint, app.DiscrepancyFilter{Status: status, Limit: n})
}

func (h *Handler) listDiscrepancies(w http.ResponseWriter, r *http.Request, endpoint string, f app.DiscrepancyFilter) {
	out, err := h.svc.Discrepancies(r.Context(), f)
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.json(w, endpoint, http.StatusOK, map[string]any{"discrepancies": out})
}

func (h *Handler) payouts(w http.ResponseWriter, r *http.Request) {
	const endpoint = "list_payouts"
	merchantID := r.Header.Get("X-Merchant-Id")
	if merchantID == "" {
		merchantID = r.URL.Query().Get("merchant_id")
	}
	n, ok := limit(r, 50)
	if !ok || (merchantID != "" && !merchantIDPattern.MatchString(merchantID)) {
		h.error(w, endpoint, http.StatusBadRequest, "validation_failed")
		return
	}
	out, err := h.svc.Payouts(r.Context(), merchantID, n)
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.json(w, endpoint, http.StatusOK, map[string]any{"payouts": out})
}

// fetch asks for a period's file outside the schedule: for ops, and for test files of banks
// settlement does not poll.
func (h *Handler) fetch(w http.ResponseWriter, r *http.Request) {
	const endpoint = "fetch_file"
	var body struct {
		Bank   string `json:"bank"`
		Period *int64 `json:"period"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Bank == "" || body.Period == nil || *body.Period < 0 {
		h.error(w, endpoint, http.StatusBadRequest, "validation_failed")
		return
	}
	if err := h.svc.RequestFile(r.Context(), body.Bank, *body.Period); err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.json(w, endpoint, http.StatusAccepted, map[string]any{"bank": body.Bank, "period": *body.Period})
}

func (h *Handler) runPayouts(w http.ResponseWriter, r *http.Request) {
	const endpoint = "run_payouts"
	id, err := h.svc.RunPayoutsNow(r.Context())
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.json(w, endpoint, http.StatusAccepted, map[string]any{"run_id": id})
}

func (h *Handler) fail(w http.ResponseWriter, r *http.Request, endpoint string, err error) {
	h.log.ErrorContext(r.Context(), "settlement request failed", slog.String("endpoint", endpoint), slog.Any("error", err))
	h.error(w, endpoint, http.StatusInternalServerError, "internal_error")
}

func (h *Handler) error(w http.ResponseWriter, endpoint string, status int, code string) {
	h.json(w, endpoint, status, map[string]any{"error": map[string]string{"code": code}})
}

func (h *Handler) json(w http.ResponseWriter, endpoint string, status int, v any) {
	h.requests.WithLabelValues(endpoint, strconv.Itoa(status)).Inc()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
