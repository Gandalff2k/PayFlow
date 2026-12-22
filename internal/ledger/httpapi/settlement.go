package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/ledger/settlement"
	"github.com/Gandalff2k/PayFlow/internal/ledger/store"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

const maxFeedPage = 1000

func (h *Handler) payable(w http.ResponseWriter, r *http.Request) {
	floor, err := strconv.ParseInt(r.URL.Query().Get("available_above"), 10, 64)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "invalid_request")
		return
	}
	out, err := store.AvailableAbove(r.Context(), h.Pool, floor)
	if err != nil {
		h.internal(w, r, "list balances", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"balances": out})
}

func (h *Handler) receivableItems(w http.ResponseWriter, r *http.Request) {
	after, err := store.ParseFeedCursor(r.URL.Query().Get("after"))
	limit := maxFeedPage
	if v := r.URL.Query().Get("limit"); err == nil && v != "" {
		limit, err = strconv.Atoi(v)
	}
	if err != nil || limit < 1 {
		writeError(w, http.StatusUnprocessableEntity, "invalid_request")
		return
	}
	items, next, err := store.ReceivableItems(r.Context(), h.Pool, r.PathValue("bank"), after, min(limit, maxFeedPage))
	if err != nil {
		h.internal(w, r, "receivable items", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "next": next.String()})
}

func (h *Handler) settle(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Bank   string             `json:"bank"`
		Totals []settlement.Total `json:"totals"`
	}
	if !h.decode(w, r, "settle", &body) {
		return
	}
	fileID := r.PathValue("file_id")
	result, err := h.settlement.Settle(r.Context(), fileID, body.Bank, body.Totals)
	if h.settlementError(w, r, "settle", err) {
		return
	}
	h.settlementCommands.WithLabelValues("settle", string(result)).Inc()
	writeJSON(w, http.StatusOK, map[string]string{"file_id": fileID, "result": string(result)})
}

func (h *Handler) releaseCaptures(w http.ResponseWriter, r *http.Request) {
	var body struct {
		PaymentIDs []uuid.UUID `json:"payment_ids"`
	}
	if !h.decode(w, r, "release", &body) {
		return
	}
	out, err := h.settlement.Release(r.Context(), r.PathValue("file_id"), body.PaymentIDs)
	if h.settlementError(w, r, "release", err) {
		return
	}
	h.settlementCommands.WithLabelValues("release", "applied").Inc()
	writeJSON(w, http.StatusOK, out)
}

func (h *Handler) reservePayout(w http.ResponseWriter, r *http.Request) {
	var body struct {
		MerchantID string         `json:"merchant_id"`
		Currency   money.Currency `json:"currency"`
	}
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		h.invalid(w, "reserve")
		return
	}
	if !h.decode(w, r, "reserve", &body) {
		return
	}
	amount, result, err := h.settlement.Reserve(r.Context(), id, body.MerchantID, body.Currency)
	if h.settlementError(w, r, "reserve", err) {
		return
	}
	h.settlementCommands.WithLabelValues("reserve", string(result)).Inc()
	writeJSON(w, http.StatusOK, map[string]any{"payout_id": id, "result": result, "amount": amount})
}

func (h *Handler) completePayout(w http.ResponseWriter, r *http.Request) {
	h.payoutCommand(w, r, "complete", h.settlement.Complete)
}

func (h *Handler) cancelPayout(w http.ResponseWriter, r *http.Request) {
	h.payoutCommand(w, r, "cancel", h.settlement.Cancel)
}

func (h *Handler) payoutCommand(w http.ResponseWriter, r *http.Request, name string, run func(context.Context, uuid.UUID) (settlement.Result, error)) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		h.invalid(w, name)
		return
	}
	result, err := run(r.Context(), id)
	if h.settlementError(w, r, name, err) {
		return
	}
	h.settlementCommands.WithLabelValues(name, string(result)).Inc()
	writeJSON(w, http.StatusOK, map[string]any{"payout_id": id, "result": result})
}

func (h *Handler) decode(w http.ResponseWriter, r *http.Request, name string, body any) bool {
	if err := json.NewDecoder(r.Body).Decode(body); err != nil {
		h.invalid(w, name)
		return false
	}
	return true
}

func (h *Handler) invalid(w http.ResponseWriter, name string) {
	h.settlementCommands.WithLabelValues(name, "invalid").Inc()
	writeError(w, http.StatusUnprocessableEntity, "invalid_request")
}

// settlementError writes the answer for a failed command and reports whether it did.
func (h *Handler) settlementError(w http.ResponseWriter, r *http.Request, name string, err error) bool {
	if err == nil {
		return false
	}
	conflict := func(code string) {
		h.settlementCommands.WithLabelValues(name, "conflict").Inc()
		writeError(w, http.StatusConflict, code)
	}
	switch {
	case errors.Is(err, settlement.ErrInvalid):
		h.invalid(w, name)
	case errors.Is(err, settlement.ErrSettlementMismatch):
		conflict("settlement_mismatch")
	case errors.Is(err, settlement.ErrNothingToPay):
		h.settlementCommands.WithLabelValues(name, "nothing_to_pay").Inc()
		writeError(w, http.StatusConflict, "nothing_to_pay")
	case errors.Is(err, settlement.ErrNotReserved):
		conflict("not_reserved")
	case errors.Is(err, settlement.ErrAlreadySettled):
		conflict("already_settled")
	case errors.Is(err, settlement.ErrReserveMismatch):
		conflict("reserve_mismatch")
	default:
		h.settlementCommands.WithLabelValues(name, "error").Inc()
		h.internal(w, r, "settlement command "+name, err)
	}
	return true
}

func (h *Handler) internal(w http.ResponseWriter, r *http.Request, op string, err error) {
	h.Log.ErrorContext(r.Context(), op+" failed", slog.Any("error", err))
	writeError(w, http.StatusInternalServerError, "internal_error")
}
