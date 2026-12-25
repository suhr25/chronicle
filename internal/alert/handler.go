package alert

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

const maxRuleBody = 1 << 20

// Handler serves alert rule and state HTTP endpoints.
type Handler struct {
	store  *Store
	engine *Engine
}

// NewHandler constructs an HTTP handler backed by store and engine.
func NewHandler(store *Store, engine *Engine) *Handler {
	return &Handler{store: store, engine: engine}
}

// Handler returns an HTTP handler with alert routes.
func (h *Handler) Handler() http.Handler {
	mux := http.NewServeMux()
	h.Register(mux)
	return mux
}

// Register mounts alert routes on mux.
func (h *Handler) Register(mux *http.ServeMux) {
	if mux == nil {
		return
	}
	mux.HandleFunc("GET /v1/alerts/rules", h.handleListRules)
	mux.HandleFunc("POST /v1/alerts/rules", h.handleCreateRule)
	mux.HandleFunc("GET /v1/alerts/rules/{id}", h.handleGetRule)
	mux.HandleFunc("PUT /v1/alerts/rules/{id}", h.handleUpdateRule)
	mux.HandleFunc("DELETE /v1/alerts/rules/{id}", h.handleDeleteRule)
	mux.HandleFunc("POST /v1/alerts/rules/{id}/evaluate", h.handleEvaluateRule)
	mux.HandleFunc("GET /v1/alerts/history", h.handleHistory)
	mux.HandleFunc("GET /v1/alerts", h.handleActive)
}

type rulesResponse struct {
	Rules []Rule `json:"rules"`
}

type alertsResponse struct {
	Alerts []ActiveAlert `json:"alerts"`
}

type historyResponse struct {
	Events []Event `json:"events"`
}

type errorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

func (h *Handler) handleListRules(w http.ResponseWriter, _ *http.Request) {
	if h == nil || h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "alert store is unavailable")
		return
	}
	rules := h.store.List()
	out := make([]Rule, 0, len(rules))
	for _, rule := range rules {
		out = append(out, rule.Redacted())
	}
	writeJSON(w, http.StatusOK, rulesResponse{Rules: out})
}

func (h *Handler) handleCreateRule(w http.ResponseWriter, r *http.Request) {
	if h == nil || h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "alert store is unavailable")
		return
	}
	rule, err := decodeRule(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	created, err := h.store.Create(rule)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, created.Redacted())
}

func (h *Handler) handleGetRule(w http.ResponseWriter, r *http.Request) {
	if h == nil || h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "alert store is unavailable")
		return
	}
	rule, err := h.store.Get(r.PathValue("id"))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rule.Redacted())
}

func (h *Handler) handleUpdateRule(w http.ResponseWriter, r *http.Request) {
	if h == nil || h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "alert store is unavailable")
		return
	}
	id := r.PathValue("id")
	existing, err := h.store.Get(id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	rule, err := decodeRule(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if rule.WebhookSecret == "" {
		rule.WebhookSecret = existing.WebhookSecret
	}
	updated, err := h.store.Update(id, rule)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if h.engine != nil && !updated.Enabled {
		h.engine.ClearRule(id)
	}
	writeJSON(w, http.StatusOK, updated.Redacted())
}

func (h *Handler) handleDeleteRule(w http.ResponseWriter, r *http.Request) {
	if h == nil || h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "alert store is unavailable")
		return
	}
	id := r.PathValue("id")
	if err := h.store.Delete(id); err != nil {
		writeStoreError(w, err)
		return
	}
	if h.engine != nil {
		h.engine.ClearRule(id)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleEvaluateRule(w http.ResponseWriter, r *http.Request) {
	if h == nil || h.engine == nil {
		writeError(w, http.StatusServiceUnavailable, "alert engine is unavailable")
		return
	}
	result, err := h.engine.EvaluateRule(r.Context(), r.PathValue("id"))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (h *Handler) handleActive(w http.ResponseWriter, _ *http.Request) {
	if h == nil || h.engine == nil {
		writeError(w, http.StatusServiceUnavailable, "alert engine is unavailable")
		return
	}
	alerts := h.engine.Active()
	if alerts == nil {
		alerts = []ActiveAlert{}
	}
	writeJSON(w, http.StatusOK, alertsResponse{Alerts: alerts})
}

func (h *Handler) handleHistory(w http.ResponseWriter, _ *http.Request) {
	if h == nil || h.engine == nil {
		writeError(w, http.StatusServiceUnavailable, "alert engine is unavailable")
		return
	}
	events := h.engine.History()
	if events == nil {
		events = []Event{}
	}
	writeJSON(w, http.StatusOK, historyResponse{Events: events})
}

func decodeRule(r *http.Request) (Rule, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRuleBody+1))
	if err != nil {
		return Rule{}, errors.New("invalid request body")
	}
	if len(body) > maxRuleBody {
		return Rule{}, errors.New("request body too large")
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return Rule{}, errors.New("request body is required")
	}
	var rule Rule
	if err := json.Unmarshal(body, &rule); err != nil {
		return Rule{}, errors.New("invalid JSON body")
	}
	return rule, nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, message string) {
	if message == "" {
		message = http.StatusText(status)
	}
	writeJSON(w, status, errorResponse{Error: message, Message: message})
}

func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, ErrInvalidRule), errors.Is(err, ErrInvalidQuery):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ErrNilStore), errors.Is(err, ErrNilEngine), errors.Is(err, ErrNilQuery), errors.Is(err, ErrClosed):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "alert request failed")
	}
}
