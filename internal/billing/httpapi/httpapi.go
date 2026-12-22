package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/billing/app"
	"github.com/Gandalff2k/PayFlow/internal/billing/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

var merchantIDPattern = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

type Handler struct {
	svc      *app.Service
	log      *slog.Logger
	requests *prometheus.CounterVec
}

func New(svc *app.Service, log *slog.Logger, reg prometheus.Registerer) *Handler {
	h := &Handler{svc: svc, log: log, requests: prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "billing_requests_total", Help: "Merchant API requests by endpoint and outcome.",
	}, []string{"endpoint", "outcome"})}
	reg.MustRegister(h.requests)
	return h
}

func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/plans", h.createPlan)
	mux.HandleFunc("GET /v1/plans", h.listPlans)
	mux.HandleFunc("POST /v1/subscriptions", h.createSubscription)
	mux.HandleFunc("GET /v1/subscriptions", h.listSubscriptions)
	mux.HandleFunc("GET /v1/subscriptions/{id}", h.getSubscription)
	mux.HandleFunc("POST /v1/subscriptions/{id}/cancel", h.cancel)
	mux.HandleFunc("GET /v1/retry-report", h.retryReport)
}

func (h *Handler) createPlan(w http.ResponseWriter, r *http.Request) {
	const endpoint = "create_plan"
	fields := map[string]string{}
	merchantID, key := identity(r, fields, true)
	var body struct {
		Name   string `json:"name"`
		Amount *struct {
			Minor    *int64 `json:"minor"`
			Currency string `json:"currency"`
		} `json:"amount"`
		Interval      string `json:"interval"`
		IntervalCount int    `json:"interval_count"`
	}
	decode(r, &body, fields)
	in := app.PlanInput{Name: body.Name, IntervalCount: body.IntervalCount}
	if n := len(body.Name); n == 0 || n > 100 {
		fields["name"] = "1 to 100 characters"
	}
	if body.Amount == nil || body.Amount.Minor == nil || *body.Amount.Minor <= 0 {
		fields["amount.minor"] = "required, positive"
	}
	if body.Amount != nil {
		cur, err := money.ParseCurrency(body.Amount.Currency)
		if err != nil {
			fields["amount.currency"] = "unknown currency"
		} else if body.Amount.Minor != nil {
			in.Amount = money.New(*body.Amount.Minor, cur)
		}
	}
	interval, err := domain.ParseInterval(body.Interval)
	if err != nil {
		fields["interval"] = "month, day or minute"
	}
	in.Interval = interval
	if body.IntervalCount <= 0 {
		fields["interval_count"] = "must be positive"
	}
	if len(fields) > 0 {
		h.write(w, endpoint, invalid(fields))
		return
	}
	resp, err := h.svc.CreatePlan(r.Context(), merchantID, key, in)
	h.respond(w, r, endpoint, resp, err)
}

func (h *Handler) listPlans(w http.ResponseWriter, r *http.Request) {
	fields := map[string]string{}
	merchantID, _ := identity(r, fields, false)
	if len(fields) > 0 {
		h.write(w, "list_plans", invalid(fields))
		return
	}
	plans, err := h.svc.ListPlans(r.Context(), merchantID)
	h.respondJSON(w, r, "list_plans", map[string]any{"plans": plans}, err)
}

func (h *Handler) createSubscription(w http.ResponseWriter, r *http.Request) {
	const endpoint = "create_subscription"
	fields := map[string]string{}
	merchantID, key := identity(r, fields, true)
	var body struct {
		PlanID      string `json:"plan_id"`
		CustomerRef string `json:"customer_ref"`
		CardToken   string `json:"card_token"`
	}
	decode(r, &body, fields)
	planID, err := uuid.Parse(body.PlanID)
	if err != nil {
		fields["plan_id"] = "required plan id"
	}
	if n := len(body.CustomerRef); n == 0 || n > 64 {
		fields["customer_ref"] = "1 to 64 characters"
	}
	if n := len(body.CardToken); n == 0 || n > 64 {
		fields["card_token"] = "1 to 64 characters"
	}
	if len(fields) > 0 {
		h.write(w, endpoint, invalid(fields))
		return
	}
	resp, err := h.svc.CreateSubscription(r.Context(), merchantID, key, app.SubscriptionInput{
		PlanID: planID, CustomerRef: body.CustomerRef, CardToken: body.CardToken,
	})
	h.respond(w, r, endpoint, resp, err)
}

func (h *Handler) listSubscriptions(w http.ResponseWriter, r *http.Request) {
	fields := map[string]string{}
	merchantID, _ := identity(r, fields, false)
	if len(fields) > 0 {
		h.write(w, "list_subscriptions", invalid(fields))
		return
	}
	subs, err := h.svc.List(r.Context(), merchantID)
	h.respondJSON(w, r, "list_subscriptions", map[string]any{"subscriptions": subs}, err)
}

func (h *Handler) getSubscription(w http.ResponseWriter, r *http.Request) {
	const endpoint = "get_subscription"
	fields := map[string]string{}
	merchantID, _ := identity(r, fields, false)
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil || len(fields) > 0 {
		h.write(w, endpoint, notFound())
		return
	}
	sub, found, err := h.svc.Get(r.Context(), merchantID, id)
	if err == nil && !found {
		h.write(w, endpoint, notFound())
		return
	}
	h.respondJSON(w, r, endpoint, sub, err)
}

// retryReport is an ops view across merchants, like the other services' operator endpoints.
func (h *Handler) retryReport(w http.ResponseWriter, r *http.Request) {
	const endpoint = "retry_report"
	var since time.Time
	if v := r.URL.Query().Get("since"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			h.write(w, endpoint, invalid(map[string]string{"since": "must be an RFC 3339 time"}))
			return
		}
		since = t
	}
	rows, err := h.svc.RetryReport(r.Context(), since, r.URL.Query().Get("customer_prefix"))
	h.respondJSON(w, r, endpoint, map[string]any{"groups": rows}, err)
}

func (h *Handler) cancel(w http.ResponseWriter, r *http.Request) {
	const endpoint = "cancel_subscription"
	fields := map[string]string{}
	merchantID, _ := identity(r, fields, false)
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil || len(fields) > 0 {
		h.write(w, endpoint, notFound())
		return
	}
	resp, err := h.svc.Cancel(r.Context(), merchantID, id)
	h.respond(w, r, endpoint, resp, err)
}

func identity(r *http.Request, fields map[string]string, needKey bool) (merchantID, key string) {
	merchantID, key = r.Header.Get("X-Merchant-Id"), r.Header.Get("Idempotency-Key")
	if !merchantIDPattern.MatchString(merchantID) {
		fields["X-Merchant-Id"] = "required, [a-z0-9_]{1,64}"
	}
	if n := len(key); needKey && (n == 0 || n > 255) {
		fields["Idempotency-Key"] = "required, 1 to 255 characters"
	}
	return merchantID, key
}

func decode(r *http.Request, v any, fields map[string]string) {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil && !errors.Is(err, io.EOF) {
		fields["body"] = "invalid JSON: " + err.Error()
	}
}

func invalid(fields map[string]string) app.Response {
	resp := app.ErrorResponse(http.StatusBadRequest, "validation_failed", "request is invalid", fields)
	resp.Outcome = "invalid"
	return resp
}

func notFound() app.Response {
	return app.ErrorResponse(http.StatusNotFound, "subscription_not_found", "subscription not found", nil)
}

func (h *Handler) respond(w http.ResponseWriter, r *http.Request, endpoint string, resp app.Response, err error) {
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.write(w, endpoint, resp)
}

func (h *Handler) respondJSON(w http.ResponseWriter, r *http.Request, endpoint string, v any, err error) {
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.requests.WithLabelValues(endpoint, "ok").Inc()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (h *Handler) write(w http.ResponseWriter, endpoint string, resp app.Response) {
	h.requests.WithLabelValues(endpoint, resp.Outcome).Inc()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.Status)
	_, _ = w.Write(resp.Body)
}

func (h *Handler) fail(w http.ResponseWriter, r *http.Request, endpoint string, err error) {
	h.log.ErrorContext(r.Context(), "request failed", slog.String("endpoint", endpoint), slog.Any("error", err))
	resp := app.ErrorResponse(http.StatusInternalServerError, "internal_error", "internal error", nil)
	resp.Outcome = "error"
	h.write(w, endpoint, resp)
}
