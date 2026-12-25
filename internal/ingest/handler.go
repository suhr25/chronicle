package ingest

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type acceptResponse struct {
	Accepted int `json:"accepted"`
}

type errorResponse struct {
	Error string `json:"error"`
}

// Handler returns an HTTP handler for /v1/logs and /v1/spans.
func (ing *Ingester) Handler() http.Handler {
	mux := http.NewServeMux()
	ing.Register(mux)
	return mux
}

// Register mounts ingest routes on mux.
func (ing *Ingester) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/logs", ing.handleLogs)
	mux.HandleFunc("POST /v1/spans", ing.handleSpans)
}

func (ing *Ingester) handleLogs(w http.ResponseWriter, r *http.Request) {
	ing.handleIngest(w, r, true)
}

func (ing *Ingester) handleSpans(w http.ResponseWriter, r *http.Request) {
	ing.handleIngest(w, r, false)
}

func (ing *Ingester) handleIngest(w http.ResponseWriter, r *http.Request, logs bool) {
	if ing.closed.Load() {
		ing.stats.rejectedRequests.Add(1)
		writeError(w, http.StatusServiceUnavailable, "ingest is shutting down")
		return
	}

	if !supportedContentType(r.Header.Get("Content-Type")) {
		ing.stats.rejectedRequests.Add(1)
		writeError(w, http.StatusUnsupportedMediaType, "unsupported content type")
		return
	}

	body, err := readRequestBody(w, r, ing.cfg.MaxBodyBytes)
	if err != nil {
		ing.writeReadError(w, err)
		return
	}

	now := time.Now()
	if logs {
		entries, decErr := decodeLogs(body, r.Header.Get("Content-Type"), ing.cfg.MaxBatchSize, now)
		if decErr != nil {
			ing.stats.rejectedRequests.Add(1)
			writeError(w, http.StatusBadRequest, decErr.Error())
			return
		}
		if err := ing.SubmitLogs(r.Context(), entries, int64(len(body))); err != nil {
			ing.writeSubmitError(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, acceptResponse{Accepted: len(entries)})
		return
	}

	spans, decErr := decodeSpans(body, r.Header.Get("Content-Type"), ing.cfg.MaxBatchSize, now)
	if decErr != nil {
		ing.stats.rejectedRequests.Add(1)
		writeError(w, http.StatusBadRequest, decErr.Error())
		return
	}
	if err := ing.SubmitSpans(r.Context(), spans, int64(len(body))); err != nil {
		ing.writeSubmitError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, acceptResponse{Accepted: len(spans)})
}

func (ing *Ingester) writeReadError(w http.ResponseWriter, err error) {
	ing.stats.rejectedRequests.Add(1)
	switch {
	case errors.Is(err, ErrTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
	case errors.Is(err, ErrUnsupportedEncoding):
		writeError(w, http.StatusUnsupportedMediaType, "unsupported content encoding")
	default:
		writeError(w, http.StatusBadRequest, err.Error())
	}
}

func (ing *Ingester) writeSubmitError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrClosed):
		ing.stats.rejectedRequests.Add(1)
		writeError(w, http.StatusServiceUnavailable, "ingest is shutting down")
	case errors.Is(err, ErrRateLimited), errors.Is(err, ErrBackpressure):
		w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds(err)))
		writeError(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, ErrInvalidPayload):
		ing.stats.rejectedRequests.Add(1)
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		ing.stats.rejectedRequests.Add(1)
		writeError(w, http.StatusInternalServerError, "failed to persist batch")
	}
}

func supportedContentType(contentType string) bool {
	media := mediaType(contentType)
	switch media {
	case "", "application/json", "application/x-ndjson", "application/ndjson":
		return true
	default:
		return false
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, message string) {
	message = strings.TrimSpace(message)
	if message == "" {
		message = http.StatusText(status)
	}
	writeJSON(w, status, errorResponse{Error: message})
}
