package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Gandalff2k/PayFlow/internal/ledger/disputes"
	"github.com/Gandalff2k/PayFlow/internal/ledger/settlement"
	"github.com/Gandalff2k/PayFlow/internal/ledger/store"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Handler struct {
	Pool               *pgxpool.Pool
	Log                *slog.Logger
	disputes           disputes.Commands
	settlement         settlement.Commands
	commands           *prometheus.CounterVec
	settlementCommands *prometheus.CounterVec
}

func New(pool *pgxpool.Pool, log *slog.Logger, reg prometheus.Registerer) *Handler {
	h := &Handler{
		Pool: pool, Log: log, disputes: disputes.Commands{Pool: pool}, settlement: settlement.Commands{Pool: pool},
		commands: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_dispute_commands_total",
			Help: "Dispute commands from the disputes saga by command and result.",
		}, []string{"command", "result"}),
		settlementCommands: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_settlement_commands_total",
			Help: "Settlement and payout commands from the settlement service by command and result.",
		}, []string{"command", "result"}),
	}
	reg.MustRegister(h.commands, h.settlementCommands)
	return h
}

func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/merchants/{id}/balances", h.balances)
	mux.HandleFunc("GET /v1/balances", h.payable)
	mux.HandleFunc("GET /v1/banks/{bank}/receivable-items", h.receivableItems)
	mux.HandleFunc("POST /v1/disputes/{id}/freeze", h.freeze)
	mux.HandleFunc("POST /v1/disputes/{id}/release", h.release)
	mux.HandleFunc("POST /v1/disputes/{id}/debit", h.debit)
	mux.HandleFunc("POST /v1/settlements/{file_id}", h.settle)
	mux.HandleFunc("POST /v1/settlements/{file_id}/releases", h.releaseCaptures)
	mux.HandleFunc("POST /v1/payouts/{id}/reserve", h.reservePayout)
	mux.HandleFunc("POST /v1/payouts/{id}/complete", h.completePayout)
	mux.HandleFunc("POST /v1/payouts/{id}/cancel", h.cancelPayout)
}

func (h *Handler) balances(w http.ResponseWriter, r *http.Request) {
	merchantID := r.PathValue("id")
	balances, err := store.MerchantBalances(r.Context(), h.Pool, merchantID)
	if err != nil {
		h.Log.ErrorContext(r.Context(), "balances failed", slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, "internal_error")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"merchant_id": merchantID, "balances": balances})
}

func (h *Handler) freeze(w http.ResponseWriter, r *http.Request) {
	var body struct {
		PaymentID  uuid.UUID    `json:"payment_id"`
		MerchantID string       `json:"merchant_id"`
		Amount     money.Amount `json:"amount"`
	}
	h.command(w, r, "freeze", &body, func(ctx context.Context, id uuid.UUID) (disputes.Result, error) {
		return h.disputes.Freeze(ctx, id, body.PaymentID, body.MerchantID, body.Amount)
	})
}

func (h *Handler) release(w http.ResponseWriter, r *http.Request) {
	h.command(w, r, "release", nil, func(ctx context.Context, id uuid.UUID) (disputes.Result, error) {
		return h.disputes.Release(ctx, id)
	})
}

func (h *Handler) debit(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Bank   string       `json:"bank"`
		CaseID string       `json:"case_id"`
		Fee    money.Amount `json:"fee"`
	}
	h.command(w, r, "debit", &body, func(ctx context.Context, id uuid.UUID) (disputes.Result, error) {
		return h.disputes.Debit(ctx, id, body.Bank, body.CaseID, body.Fee)
	})
}

func (h *Handler) command(w http.ResponseWriter, r *http.Request, name string, body any, run func(context.Context, uuid.UUID) (disputes.Result, error)) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err == nil && body != nil {
		err = json.NewDecoder(r.Body).Decode(body)
	}
	if err != nil {
		h.commands.WithLabelValues(name, "invalid").Inc()
		writeError(w, http.StatusUnprocessableEntity, "invalid_request")
		return
	}
	result, err := run(r.Context(), id)
	switch {
	case err == nil:
		h.commands.WithLabelValues(name, string(result)).Inc()
		writeJSON(w, http.StatusOK, map[string]string{"dispute_id": id.String(), "result": string(result)})
	case errors.Is(err, disputes.ErrInvalid):
		h.commands.WithLabelValues(name, "invalid").Inc()
		writeError(w, http.StatusUnprocessableEntity, "invalid_request")
	case errors.Is(err, disputes.ErrNotFrozen):
		h.conflict(w, name, "not_frozen")
	case errors.Is(err, disputes.ErrAlreadySettled):
		h.conflict(w, name, "already_settled")
	case errors.Is(err, disputes.ErrFreezeMismatch):
		h.conflict(w, name, "freeze_mismatch")
	default:
		h.commands.WithLabelValues(name, "error").Inc()
		h.Log.ErrorContext(r.Context(), "dispute command failed", slog.String("command", name), slog.String("dispute_id", id.String()), slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, "internal_error")
	}
}

func (h *Handler) conflict(w http.ResponseWriter, name, code string) {
	h.commands.WithLabelValues(name, "conflict").Inc()
	writeError(w, http.StatusConflict, code)
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
