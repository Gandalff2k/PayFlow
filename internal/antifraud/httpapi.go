package antifraud

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
)

type HTTPHandler struct {
	store *Store
	log   *slog.Logger
	// minShadowChecks is how many checks a shadow version must see before it may be activated.
	minShadowChecks int64
}

func NewHTTPHandler(store *Store, minShadowChecks int64, log *slog.Logger) *HTTPHandler {
	return &HTTPHandler{store: store, minShadowChecks: minShadowChecks, log: log}
}

func (h *HTTPHandler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/decisions", h.decisions)
	mux.HandleFunc("GET /v1/blocklist", h.blocklist)
	mux.HandleFunc("POST /v1/blocklist", h.block)
	mux.HandleFunc("DELETE /v1/blocklist/{kind}/{value}", h.unblock)
	mux.HandleFunc("GET /v1/rules", h.listRules)
	mux.HandleFunc("POST /v1/rules", h.createRule)
	mux.HandleFunc("POST /v1/rules/{id}/versions/{version}/activate", h.activate)
	mux.HandleFunc("POST /v1/rules/{id}/versions/{version}/retire", h.retire)
	mux.HandleFunc("GET /v1/scoring", h.getScoring)
	mux.HandleFunc("PUT /v1/scoring", h.setScoring)
	mux.HandleFunc("GET /v1/rule-hits", h.ruleHits)
}

func (h *HTTPHandler) listRules(w http.ResponseWriter, r *http.Request) {
	out, err := h.store.ListRules(r.Context())
	if err != nil {
		h.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rules": out, "min_shadow_checks": h.minShadowChecks})
}

func (h *HTTPHandler) createRule(w http.ResponseWriter, r *http.Request) {
	var in Rule
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "validation_failed", "a JSON rule is required")
		return
	}
	if in.AppliesTo == "" {
		in.AppliesTo = AppliesAll
	}
	out, err := h.store.CreateVersion(r.Context(), in)
	h.ruleResult(w, r, http.StatusCreated, out, err)
}

func (h *HTTPHandler) activate(w http.ResponseWriter, r *http.Request) {
	version, ok := pathVersion(w, r)
	if !ok {
		return
	}
	out, err := h.store.Activate(r.Context(), r.PathValue("id"), version, h.minShadowChecks)
	h.ruleResult(w, r, http.StatusOK, out, err)
}

func (h *HTTPHandler) retire(w http.ResponseWriter, r *http.Request) {
	version, ok := pathVersion(w, r)
	if !ok {
		return
	}
	out, err := h.store.Retire(r.Context(), r.PathValue("id"), version)
	h.ruleResult(w, r, http.StatusOK, out, err)
}

func pathVersion(w http.ResponseWriter, r *http.Request) (int, bool) {
	v, err := strconv.Atoi(r.PathValue("version"))
	if err != nil || v < 1 {
		writeError(w, http.StatusNotFound, "not_found", "no such rule version")
		return 0, false
	}
	return v, true
}

func (h *HTTPHandler) ruleResult(w http.ResponseWriter, r *http.Request, status int, out Rule, err error) {
	switch {
	case err == nil:
		writeJSON(w, status, out)
	case errors.Is(err, ErrInvalidRule):
		writeError(w, http.StatusUnprocessableEntity, "invalid_rule", err.Error())
	case errors.Is(err, ErrRuleNotFound):
		writeError(w, http.StatusNotFound, "not_found", "no such rule version")
	case errors.Is(err, ErrRuleMode), errors.Is(err, ErrShadowVolume):
		writeError(w, http.StatusConflict, "not_allowed", err.Error())
	default:
		h.internal(w, r, err)
	}
}

func (h *HTTPHandler) getScoring(w http.ResponseWriter, r *http.Request) {
	sc, err := h.store.Scoring(r.Context())
	if err != nil {
		h.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sc)
}

func (h *HTTPHandler) setScoring(w http.ResponseWriter, r *http.Request) {
	var in Scoring
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "validation_failed", "challenge_at and decline_at are required")
		return
	}
	out, err := h.store.SetScoring(r.Context(), in)
	switch {
	case errors.Is(err, ErrInvalidRule):
		writeError(w, http.StatusUnprocessableEntity, "invalid_scoring", err.Error())
	case err != nil:
		h.internal(w, r, err)
	default:
		writeJSON(w, http.StatusOK, out)
	}
}

const ruleHitsPage = 5000

type hitsNext struct {
	Since string    `json:"since"`
	After uuid.UUID `json:"after"`
}

// ruleHits pages through decisions oldest first, from since (inclusive). While more remain, next
// holds the query for the following page. created_at is when the deciding transaction started, so
// a decision still committing can land behind a page already read: the report is meant for after
// a run, not during one.
func (h *HTTPHandler) ruleHits(w http.ResponseWriter, r *http.Request) {
	var cursor HitsCursor
	q := r.URL.Query()
	if v := q.Get("since"); v != "" {
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "validation_failed", "since must be an RFC 3339 time")
			return
		}
		cursor.CreatedAt = t
	}
	if v := q.Get("after"); v != "" {
		id, err := uuid.Parse(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "validation_failed", "after must be a payment id")
			return
		}
		cursor.PaymentID = id
	}
	out, err := h.store.HitsAfter(r.Context(), cursor, ruleHitsPage+1)
	if err != nil {
		h.internal(w, r, err)
		return
	}
	var next *hitsNext
	if len(out) > ruleHitsPage {
		out = out[:ruleHitsPage]
		last := out[len(out)-1]
		next = &hitsNext{Since: last.CreatedAt.Format(time.RFC3339Nano), After: last.PaymentID}
	}
	writeJSON(w, http.StatusOK, map[string]any{"decisions": out, "next": next})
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
