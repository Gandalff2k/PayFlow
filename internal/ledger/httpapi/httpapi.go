package httpapi

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Gandalff2k/PayFlow/internal/ledger/store"
)

type Handler struct {
	Pool *pgxpool.Pool
	Log  *slog.Logger
}

func (h Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/merchants/{id}/balances", h.balances)
}

func (h Handler) balances(w http.ResponseWriter, r *http.Request) {
	merchantID := r.PathValue("id")
	balances, err := store.MerchantBalances(r.Context(), h.Pool, merchantID)
	if err != nil {
		h.Log.ErrorContext(r.Context(), "balances failed", slog.Any("error", err))
		http.Error(w, `{"error":{"code":"internal_error","message":"internal error"}}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"merchant_id": merchantID, "balances": balances})
}
