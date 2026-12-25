package api

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/query"
	"github.com/suhr25/chronicle/internal/storage"
	"github.com/suhr25/chronicle/internal/trace"
)

type errorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
	Line    int    `json:"line"`
	Column  int    `json:"column"`
	Offset  int    `json:"offset"`
	Token   string `json:"token,omitempty"`
	Snippet string `json:"snippet,omitempty"`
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
	writeJSON(w, status, errorResponse{
		Error:   message,
		Message: message,
		Line:    1,
		Column:  1,
	})
}

func writeParseError(w http.ResponseWriter, err error) {
	var pe *cql.ParseError
	if errors.As(err, &pe) && pe != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{
			Error:   pe.Message,
			Message: pe.Message,
			Line:    pe.Line,
			Column:  pe.Column,
			Offset:  pe.Offset,
			Token:   pe.Token,
			Snippet: pe.Snippet,
		})
		return
	}
	writeError(w, http.StatusBadRequest, err.Error())
}

func writeQueryError(w http.ResponseWriter, err error) {
	if err == nil {
		writeError(w, http.StatusInternalServerError, "query failed")
		return
	}
	var pe *cql.ParseError
	switch {
	case errors.As(err, &pe):
		writeParseError(w, err)
	case errors.Is(err, query.ErrInvalidRequest), errors.Is(err, query.ErrUnsupportedStage), errors.Is(err, storage.ErrInvalidQuery), errors.Is(err, trace.ErrInvalidTimeRange):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, trace.ErrTraceNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, storage.ErrClosed), errors.Is(err, query.ErrNilEngine), errors.Is(err, trace.ErrNilService):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	case isTimeout(err):
		writeError(w, http.StatusGatewayTimeout, "request timed out")
	default:
		writeError(w, http.StatusInternalServerError, "query failed")
	}
}

func isTimeout(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, http.ErrHandlerTimeout) {
		return true
	}
	type timeout interface {
		Timeout() bool
	}
	var t timeout
	return errors.As(err, &t) && t.Timeout()
}
