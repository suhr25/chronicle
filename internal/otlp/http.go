package otlp

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/suhr25/chronicle/internal/ingest"
	"github.com/suhr25/chronicle/internal/model"
)

const (
	contentTypeProtobuf = "application/x-protobuf"
	contentTypeJSON     = "application/json"
)

// Receiver accepts OTLP/HTTP export requests and submits translated records
// to an ingest pipeline.
type Receiver struct {
	ingest *ingest.Ingester
}

// NewReceiver constructs an OTLP/HTTP receiver bound to ingest.
func NewReceiver(ing *ingest.Ingester) *Receiver {
	return &Receiver{ingest: ing}
}

// Handler returns an HTTP handler for the OTLP log and trace routes.
func (r *Receiver) Handler() http.Handler {
	mux := http.NewServeMux()
	r.Register(mux)
	return mux
}

// Register mounts OTLP HTTP routes on mux. Paths are chosen so they do not
// collide with the JSON ingest endpoints at /v1/logs and /v1/spans.
func (r *Receiver) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/otlp/logs", r.handleLogs)
	mux.HandleFunc("POST /v1/otlp/traces", r.handleTraces)
	mux.HandleFunc("POST /v1/traces", r.handleTraces)
}

func (r *Receiver) handleLogs(w http.ResponseWriter, req *http.Request) {
	r.handleExport(w, req, true)
}

func (r *Receiver) handleTraces(w http.ResponseWriter, req *http.Request) {
	r.handleExport(w, req, false)
}

func (r *Receiver) handleExport(w http.ResponseWriter, req *http.Request, logs bool) {
	if r.ingest == nil {
		writeHTTPError(w, http.StatusServiceUnavailable, "otlp receiver is not ready")
		return
	}

	media, err := requestMediaType(req.Header.Get("Content-Type"))
	if err != nil {
		writeHTTPError(w, http.StatusUnsupportedMediaType, err.Error())
		return
	}

	body, err := readRequestBody(w, req, r.ingest.Config().MaxBodyBytes)
	if err != nil {
		r.writeReadError(w, err)
		return
	}

	if logs {
		exportReq := &collogspb.ExportLogsServiceRequest{}
		if decErr := unmarshalExport(media, body, exportReq); decErr != nil {
			writeHTTPError(w, http.StatusBadRequest, decErr.Error())
			return
		}
		entries, convErr := ConvertLogs(exportReq)
		if convErr != nil {
			writeHTTPError(w, http.StatusBadRequest, convErr.Error())
			return
		}
		if submitErr := r.submitLogs(req, entries, int64(len(body))); submitErr != nil {
			r.writeSubmitError(w, submitErr)
			return
		}
		writeExportResponse(w, media, &collogspb.ExportLogsServiceResponse{})
		return
	}

	exportReq := &coltracepb.ExportTraceServiceRequest{}
	if decErr := unmarshalExport(media, body, exportReq); decErr != nil {
		writeHTTPError(w, http.StatusBadRequest, decErr.Error())
		return
	}
	spans, convErr := ConvertTraces(exportReq)
	if convErr != nil {
		writeHTTPError(w, http.StatusBadRequest, convErr.Error())
		return
	}
	if submitErr := r.submitSpans(req, spans, int64(len(body))); submitErr != nil {
		r.writeSubmitError(w, submitErr)
		return
	}
	writeExportResponse(w, media, &coltracepb.ExportTraceServiceResponse{})
}

func (r *Receiver) submitLogs(req *http.Request, entries []model.LogEntry, payloadBytes int64) error {
	if len(entries) == 0 {
		return nil
	}
	return r.ingest.SubmitLogs(req.Context(), entries, payloadBytes)
}

func (r *Receiver) submitSpans(req *http.Request, spans []model.Span, payloadBytes int64) error {
	if len(spans) == 0 {
		return nil
	}
	return r.ingest.SubmitSpans(req.Context(), spans, payloadBytes)
}

func (r *Receiver) writeReadError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrTooLarge):
		writeHTTPError(w, http.StatusRequestEntityTooLarge, "request body too large")
	case errors.Is(err, ErrUnsupportedEncoding):
		writeHTTPError(w, http.StatusUnsupportedMediaType, "unsupported content encoding")
	default:
		writeHTTPError(w, http.StatusBadRequest, err.Error())
	}
}

func (r *Receiver) writeSubmitError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ingest.ErrClosed):
		writeHTTPError(w, http.StatusServiceUnavailable, "ingest is shutting down")
	case errors.Is(err, ingest.ErrRateLimited), errors.Is(err, ingest.ErrBackpressure):
		w.Header().Set("Retry-After", "1")
		writeHTTPError(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, ingest.ErrInvalidPayload):
		writeHTTPError(w, http.StatusBadRequest, err.Error())
	default:
		writeHTTPError(w, http.StatusInternalServerError, "failed to persist batch")
	}
}

func requestMediaType(contentType string) (string, error) {
	switch mediaType(contentType) {
	case "", contentTypeProtobuf, "application/protobuf":
		return contentTypeProtobuf, nil
	case contentTypeJSON:
		return contentTypeJSON, nil
	default:
		return "", fmt.Errorf("%w: %s", ErrUnsupportedMediaType, contentType)
	}
}

func unmarshalExport(media string, body []byte, msg proto.Message) error {
	if media == contentTypeJSON {
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(body, msg); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidPayload, err)
		}
		return nil
	}
	if err := proto.Unmarshal(body, msg); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPayload, err)
	}
	return nil
}

func writeExportResponse(w http.ResponseWriter, media string, msg proto.Message) {
	var (
		payload []byte
		err     error
	)
	if media == contentTypeJSON {
		payload, err = protojson.Marshal(msg)
		w.Header().Set("Content-Type", contentTypeJSON)
	} else {
		payload, err = proto.Marshal(msg)
		w.Header().Set("Content-Type", contentTypeProtobuf)
	}
	if err != nil {
		writeHTTPError(w, http.StatusInternalServerError, "failed to encode response")
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
}

func writeHTTPError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", contentTypeJSON)
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"error":` + strconv.Quote(message) + `}`))
}
