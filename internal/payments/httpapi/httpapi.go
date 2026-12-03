package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/payments/app"
	"github.com/Gandalff2k/PayFlow/internal/payments/domain"
	"github.com/Gandalff2k/PayFlow/internal/platform/logging"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const (
	defaultListLimit = 50
	maxListLimit     = 200
)

var merchantIDPattern = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

type Handler struct {
	svc      *app.Service
	log      *slog.Logger
	requests *prometheus.CounterVec
}

func New(svc *app.Service, log *slog.Logger, reg prometheus.Registerer) *Handler {
	h := &Handler{
		svc: svc,
		log: log,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "payments_requests_total",
			Help: "Merchant API requests by endpoint and outcome.",
		}, []string{"endpoint", "outcome"}),
	}
	reg.MustRegister(h.requests)
	return h
}

func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/payments", h.createPayment)
	mux.HandleFunc("POST /v1/payments/{id}/refunds", h.createRefund)
	mux.HandleFunc("GET /v1/payments/{id}", h.getPayment)
	mux.HandleFunc("POST /v1/payments/{id}/confirm", h.confirm)
	mux.HandleFunc("GET /v1/payments", h.listPayments)
	mux.HandleFunc("POST /v1/customers/erasures", h.createErasure)
	mux.HandleFunc("GET /v1/customers/erasures/{id}", h.getErasure)
	// Not merchant-scoped: for services inside the platform (disputes finds a chargeback's
	// merchant here). The edge must not expose /internal/.
	mux.HandleFunc("GET /internal/v1/payments/{id}", h.getPaymentInternal)
}

type amountJSON struct {
	Minor    *int64 `json:"minor"`
	Currency string `json:"currency"`
}

func (a *amountJSON) parse(fields map[string]string) money.Amount {
	if a.Minor == nil {
		fields["amount.minor"] = "required"
	} else if *a.Minor <= 0 {
		fields["amount.minor"] = "must be positive"
	}
	cur, err := money.ParseCurrency(a.Currency)
	if err != nil {
		fields["amount.currency"] = "unknown currency"
	}
	if len(fields) > 0 {
		return money.Amount{}
	}
	return money.New(*a.Minor, cur)
}

func (h *Handler) createPayment(w http.ResponseWriter, r *http.Request) {
	const endpoint = "create_payment"
	fields := map[string]string{}
	merchantID, key := requestIdentity(r, fields)
	var body struct {
		Amount      *amountJSON     `json:"amount"`
		CardToken   string          `json:"card_token"`
		Description string          `json:"description"`
		Customer    domain.Customer `json:"customer"`
	}
	if !decodeBody(r, &body, fields) {
		h.write(w, endpoint, invalid(fields))
		return
	}
	for name, v := range map[string]string{"customer.email": body.Customer.Email, "customer.ip": body.Customer.IP, "customer.device_id": body.Customer.DeviceID} {
		if len(v) > 255 {
			fields[name] = "at most 255 characters"
		}
	}
	var amount money.Amount
	if body.Amount == nil {
		fields["amount"] = "required"
	} else {
		amount = body.Amount.parse(fields)
	}
	if n := len(body.CardToken); n == 0 || n > 64 {
		fields["card_token"] = "1 to 64 characters"
	}
	if len(body.Description) > 255 {
		fields["description"] = "at most 255 characters"
	}
	if len(fields) > 0 {
		h.write(w, endpoint, invalid(fields))
		return
	}

	resp, err := h.svc.Charge(r.Context(), app.ChargeRequest{
		MerchantID: merchantID, IdempotencyKey: key, Amount: amount,
		CardToken: body.CardToken, Description: body.Description, Customer: body.Customer,
	})
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.write(w, endpoint, resp)
}

func (h *Handler) createRefund(w http.ResponseWriter, r *http.Request) {
	const endpoint = "create_refund"
	fields := map[string]string{}
	merchantID, key := requestIdentity(r, fields)
	paymentID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		h.write(w, endpoint, app.ErrorResponse(http.StatusNotFound, "payment_not_found", "payment not found", nil))
		return
	}
	var body struct {
		Amount *amountJSON `json:"amount"`
		Reason string      `json:"reason"`
	}
	if !decodeBody(r, &body, fields) {
		h.write(w, endpoint, invalid(fields))
		return
	}
	var amount *money.Amount
	if body.Amount != nil {
		a := body.Amount.parse(fields)
		amount = &a
	}
	if len(body.Reason) > 255 {
		fields["reason"] = "at most 255 characters"
	}
	if len(fields) > 0 {
		h.write(w, endpoint, invalid(fields))
		return
	}

	resp, err := h.svc.Refund(r.Context(), app.RefundRequest{
		MerchantID: merchantID, IdempotencyKey: key, PaymentID: paymentID, Amount: amount, Reason: body.Reason,
	})
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.write(w, endpoint, resp)
}

// confirm needs no Idempotency-Key: it reads the challenge's result from the ACS and moves the
// payment on only from requires_action, so a repeat returns the payment as it is.
func (h *Handler) confirm(w http.ResponseWriter, r *http.Request) {
	const endpoint = "confirm_payment"
	merchantID := r.Header.Get("X-Merchant-Id")
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil || !merchantIDPattern.MatchString(merchantID) {
		h.write(w, endpoint, app.ErrorResponse(http.StatusNotFound, "payment_not_found", "payment not found", nil))
		return
	}
	resp, err := h.svc.Confirm(r.Context(), merchantID, id)
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.write(w, endpoint, resp)
}

func (h *Handler) getPayment(w http.ResponseWriter, r *http.Request) {
	const endpoint = "get_payment"
	merchantID := r.Header.Get("X-Merchant-Id")
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil || !merchantIDPattern.MatchString(merchantID) {
		h.write(w, endpoint, app.ErrorResponse(http.StatusNotFound, "payment_not_found", "payment not found", nil))
		return
	}
	logging.SetCorrelationID(r.Context(), id.String())
	payment, found, err := h.svc.Get(r.Context(), merchantID, id)
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	if !found {
		h.write(w, endpoint, app.ErrorResponse(http.StatusNotFound, "payment_not_found", "payment not found", nil))
		return
	}
	h.writeJSON(w, endpoint, payment)
}

func (h *Handler) createErasure(w http.ResponseWriter, r *http.Request) {
	const endpoint = "create_erasure"
	merchantID := r.Header.Get("X-Merchant-Id")
	fields := map[string]string{}
	if !merchantIDPattern.MatchString(merchantID) {
		fields["X-Merchant-Id"] = "required"
	}
	var body app.ErasureRequest
	decodeBody(r, &body, fields)
	if len(fields) > 0 {
		h.write(w, endpoint, invalid(fields))
		return
	}
	resp, err := h.svc.Erase(r.Context(), merchantID, body)
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.write(w, endpoint, resp)
}

func (h *Handler) getErasure(w http.ResponseWriter, r *http.Request) {
	const endpoint = "get_erasure"
	merchantID := r.Header.Get("X-Merchant-Id")
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil || !merchantIDPattern.MatchString(merchantID) {
		h.write(w, endpoint, app.ErrorResponse(http.StatusNotFound, "erasure_not_found", "erasure not found", nil))
		return
	}
	erasure, found, err := h.svc.GetErasure(r.Context(), merchantID, id)
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	if !found {
		h.write(w, endpoint, app.ErrorResponse(http.StatusNotFound, "erasure_not_found", "erasure not found", nil))
		return
	}
	h.writeJSON(w, endpoint, erasure)
}

func (h *Handler) getPaymentInternal(w http.ResponseWriter, r *http.Request) {
	const endpoint = "get_payment_internal"
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		h.write(w, endpoint, app.ErrorResponse(http.StatusNotFound, "payment_not_found", "payment not found", nil))
		return
	}
	payment, found, err := h.svc.GetInternal(r.Context(), id)
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	if !found {
		h.write(w, endpoint, app.ErrorResponse(http.StatusNotFound, "payment_not_found", "payment not found", nil))
		return
	}
	h.writeJSON(w, endpoint, payment)
}

func (h *Handler) listPayments(w http.ResponseWriter, r *http.Request) {
	const endpoint = "list_payments"
	fields := map[string]string{}
	merchantID := r.Header.Get("X-Merchant-Id")
	if !merchantIDPattern.MatchString(merchantID) {
		fields["X-Merchant-Id"] = "required, [a-z0-9_]{1,64}"
	}
	limit := defaultListLimit
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxListLimit {
			fields["limit"] = "1 to 200"
		}
		limit = n
	}
	var before *uuid.UUID
	if v := r.URL.Query().Get("before"); v != "" {
		id, err := uuid.Parse(v)
		if err != nil {
			fields["before"] = "must be a payment id"
		}
		before = &id
	}
	if len(fields) > 0 {
		h.write(w, endpoint, invalid(fields))
		return
	}
	payments, err := h.svc.List(r.Context(), merchantID, r.URL.Query().Get("bank"), before, limit)
	if err != nil {
		h.fail(w, r, endpoint, err)
		return
	}
	h.writeJSON(w, endpoint, map[string]any{"payments": payments})
}

func requestIdentity(r *http.Request, fields map[string]string) (merchantID, key string) {
	merchantID, key = r.Header.Get("X-Merchant-Id"), r.Header.Get("Idempotency-Key")
	if !merchantIDPattern.MatchString(merchantID) {
		fields["X-Merchant-Id"] = "required, [a-z0-9_]{1,64}"
	}
	if n := len(key); n == 0 || n > 255 {
		fields["Idempotency-Key"] = "required, 1 to 255 characters"
	}
	return merchantID, key
}

// decodeBody accepts an empty body (refunds have only optional fields).
func decodeBody(r *http.Request, v any, fields map[string]string) bool {
	err := json.NewDecoder(r.Body).Decode(v)
	if err == nil || errors.Is(err, io.EOF) {
		return true
	}
	fields["body"] = "invalid JSON: " + err.Error()
	return false
}

func invalid(fields map[string]string) app.Response {
	resp := app.ErrorResponse(http.StatusBadRequest, "validation_failed", "request is invalid", fields)
	resp.Outcome = "invalid"
	return resp
}

func (h *Handler) write(w http.ResponseWriter, endpoint string, resp app.Response) {
	h.requests.WithLabelValues(endpoint, resp.Outcome).Inc()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.Status)
	_, _ = w.Write(resp.Body)
}

func (h *Handler) writeJSON(w http.ResponseWriter, endpoint string, v any) {
	h.requests.WithLabelValues(endpoint, "ok").Inc()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (h *Handler) fail(w http.ResponseWriter, r *http.Request, endpoint string, err error) {
	h.log.ErrorContext(r.Context(), "request failed", slog.String("endpoint", endpoint), slog.Any("error", err))
	resp := app.ErrorResponse(http.StatusInternalServerError, "internal_error", "internal error", nil)
	resp.Outcome = "error"
	h.write(w, endpoint, resp)
}
