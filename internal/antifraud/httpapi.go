package antifraud

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
)

type HTTPHandler struct {
	store *Store
	log   *slog.Logger
}

func NewHTTPHandler(store *Store, log *slog.Logger) *HTTPHandler {
	return &HTTPHandler{store: store, log: log}
}

func (h *HTTPHandler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/decisions", h.decisions)
	mux.HandleFunc("GET /v1/blocklist", h.blocklist)
	mux.HandleFunc("POST /v1/blocklist", h.block)
	mux.HandleFunc("DELETE /v1/blocklist/{kind}/{value}", h.unblock)
}

func (h *HTTPHandler) decisions(w http.ResponseWriter, r *http.Request) {
	merchantID := r.Header.Get("X-Merchant-Id")
	if merchantID == "" {
		writeError(w, http.StatusUnauthorized, "missing_merchant", "X-Merchant-Id is required")
		return
	}
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 500 {
			writeError(w, http.StatusBadRequest, "validation_failed", "limit must be 1..500")
			return
		}
		limit = n
	}
	out, err := h.store.ListDecisions(r.Context(), merchantID, limit)
	if err != nil {
		h.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"decisions": out})
}

func (h *HTTPHandler) blocklist(w http.ResponseWriter, r *http.Request) {
	out, err := h.store.Blocklist(r.Context())
	if err != nil {
		h.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": out})
}

func (h *HTTPHandler) block(w http.ResponseWriter, r *http.Request) {
	var e BlocklistEntry
	if err := json.NewDecoder(r.Body).Decode(&e); err != nil || !slices.Contains(BlocklistKinds, e.Kind) || e.Value == "" {
		writeError(w, http.StatusBadRequest, "validation_failed", "kind (card, device, ip, email) and value are required")
		return
	}
	if err := h.store.Block(r.Context(), e); err != nil {
		h.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"kind": e.Kind, "value": e.Value, "reason": e.Reason})
}

func (h *HTTPHandler) unblock(w http.ResponseWriter, r *http.Request) {
	found, err := h.store.Unblock(r.Context(), r.PathValue("kind"), r.PathValue("value"))
	switch {
	case err != nil:
		h.internal(w, r, err)
	case !found:
		writeError(w, http.StatusNotFound, "not_found", "no such blocklist entry")
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (h *HTTPHandler) internal(w http.ResponseWriter, r *http.Request, err error) {
	h.log.ErrorContext(r.Context(), "request failed", slog.Any("error", err))
	writeError(w, http.StatusInternalServerError, "internal_error", "internal error")
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
