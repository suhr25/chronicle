package ingest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

type logBatchPayload struct {
	Logs []json.RawMessage `json:"logs"`
}

type spanBatchPayload struct {
	Spans []json.RawMessage `json:"spans"`
}

type logJSON struct {
	Timestamp         json.RawMessage   `json:"timestamp"`
	ObservedTimestamp json.RawMessage   `json:"observed_timestamp"`
	Severity          json.RawMessage   `json:"severity"`
	Service           string            `json:"service"`
	Body              string            `json:"body"`
	Message           string            `json:"message"`
	TraceID           string            `json:"trace_id"`
	SpanID            string            `json:"span_id"`
	Labels            json.RawMessage   `json:"labels"`
	Attributes        map[string]string `json:"attributes"`
}

type spanJSON struct {
	TraceID       string            `json:"trace_id"`
	SpanID        string            `json:"span_id"`
	ParentSpanID  string            `json:"parent_span_id"`
	Service       string            `json:"service"`
	Name          string            `json:"name"`
	Kind          json.RawMessage   `json:"kind"`
	StartTime     json.RawMessage   `json:"start_time"`
	EndTime       json.RawMessage   `json:"end_time"`
	Status        json.RawMessage   `json:"status"`
	StatusMessage string            `json:"status_message"`
	Labels        json.RawMessage   `json:"labels"`
	Attributes    map[string]string `json:"attributes"`
	Events        []spanEventJSON   `json:"events"`
}

type spanEventJSON struct {
	Timestamp  json.RawMessage   `json:"timestamp"`
	Name       string            `json:"name"`
	Attributes map[string]string `json:"attributes"`
}

type statusJSON struct {
	Code    json.RawMessage `json:"code"`
	Message string          `json:"message"`
}

func decodeLogs(body []byte, contentType string, maxBatch int, now time.Time) ([]model.LogEntry, error) {
	if isNDJSON(contentType) {
		return decodeLogNDJSON(body, maxBatch, now)
	}
	return decodeLogBatch(body, maxBatch, now)
}

func decodeSpans(body []byte, contentType string, maxBatch int, now time.Time) ([]model.Span, error) {
	if isNDJSON(contentType) {
		return decodeSpanNDJSON(body, maxBatch, now)
	}
	return decodeSpanBatch(body, maxBatch, now)
}

func isNDJSON(contentType string) bool {
	media := mediaType(contentType)
	return media == "application/x-ndjson" || media == "application/ndjson"
}

func mediaType(contentType string) string {
	media, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(contentType)), ";")
	return strings.TrimSpace(media)
}

func decodeLogBatch(body []byte, maxBatch int, now time.Time) ([]model.LogEntry, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("%w: empty body", ErrInvalidPayload)
	}

	var payload logBatchPayload
	if err := json.Unmarshal(trimmed, &payload); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPayload, err)
	}
	if payload.Logs == nil {
		return nil, fmt.Errorf("%w: missing logs array", ErrInvalidPayload)
	}
	if len(payload.Logs) > maxBatch {
		return nil, fmt.Errorf("%w: batch size %d exceeds max_batch_size %d", ErrInvalidPayload, len(payload.Logs), maxBatch)
	}

	out := make([]model.LogEntry, 0, len(payload.Logs))
	for i, raw := range payload.Logs {
		entry, err := parseLog(raw, now)
		if err != nil {
			return nil, fmt.Errorf("%w: log %d: %w", ErrInvalidPayload, i, err)
		}
		out = append(out, entry)
	}
	return out, nil
}

func decodeSpanBatch(body []byte, maxBatch int, now time.Time) ([]model.Span, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("%w: empty body", ErrInvalidPayload)
	}

	var payload spanBatchPayload
	if err := json.Unmarshal(trimmed, &payload); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPayload, err)
	}
	if payload.Spans == nil {
		return nil, fmt.Errorf("%w: missing spans array", ErrInvalidPayload)
	}
	if len(payload.Spans) > maxBatch {
		return nil, fmt.Errorf("%w: batch size %d exceeds max_batch_size %d", ErrInvalidPayload, len(payload.Spans), maxBatch)
	}

	out := make([]model.Span, 0, len(payload.Spans))
	for i, raw := range payload.Spans {
		span, err := parseSpan(raw, now)
		if err != nil {
			return nil, fmt.Errorf("%w: span %d: %w", ErrInvalidPayload, i, err)
		}
		out = append(out, span)
	}
	return out, nil
}

func decodeLogNDJSON(body []byte, maxBatch int, now time.Time) ([]model.LogEntry, error) {
	lines := splitNDJSON(body)
	if len(lines) > maxBatch {
		return nil, fmt.Errorf("%w: batch size %d exceeds max_batch_size %d", ErrInvalidPayload, len(lines), maxBatch)
	}
	out := make([]model.LogEntry, 0, len(lines))
	for i, line := range lines {
		entry, err := parseLog(line, now)
		if err != nil {
			return nil, fmt.Errorf("%w: log %d: %w", ErrInvalidPayload, i, err)
		}
		out = append(out, entry)
	}
	return out, nil
}

func decodeSpanNDJSON(body []byte, maxBatch int, now time.Time) ([]model.Span, error) {
	lines := splitNDJSON(body)
	if len(lines) > maxBatch {
		return nil, fmt.Errorf("%w: batch size %d exceeds max_batch_size %d", ErrInvalidPayload, len(lines), maxBatch)
	}
	out := make([]model.Span, 0, len(lines))
	for i, line := range lines {
		span, err := parseSpan(line, now)
		if err != nil {
			return nil, fmt.Errorf("%w: span %d: %w", ErrInvalidPayload, i, err)
		}
		out = append(out, span)
	}
	return out, nil
}

func splitNDJSON(body []byte) [][]byte {
	rawLines := bytes.Split(body, []byte{'\n'})
	out := make([][]byte, 0, len(rawLines))
	for _, line := range rawLines {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		out = append(out, line)
	}
	return out
}

func parseLog(raw []byte, now time.Time) (model.LogEntry, error) {
	var in logJSON
	if err := json.Unmarshal(raw, &in); err != nil {
		return model.LogEntry{}, err
	}

	ts, err := parseTimestamp(in.Timestamp, now)
	if err != nil {
		return model.LogEntry{}, fmt.Errorf("timestamp: %w", err)
	}
	observed, err := parseTimestamp(in.ObservedTimestamp, now)
	if err != nil {
		return model.LogEntry{}, fmt.Errorf("observed_timestamp: %w", err)
	}

	sev := model.SeverityInfo
	if len(bytes.TrimSpace(in.Severity)) > 0 && string(bytes.TrimSpace(in.Severity)) != "null" {
		sev, err = parseSeverity(in.Severity)
		if err != nil {
			return model.LogEntry{}, err
		}
	}

	labels, err := parseLabels(in.Labels)
	if err != nil {
		return model.LogEntry{}, err
	}

	body := in.Body
	if body == "" {
		body = in.Message
	}

	entry := model.LogEntry{
		Timestamp:         ts,
		ObservedTimestamp: observed,
		Severity:          sev,
		Service:           in.Service,
		Body:              body,
		Labels:            labels,
		Attributes:        in.Attributes,
	}
	if strings.TrimSpace(in.TraceID) != "" {
		id, err := model.ParseTraceID(in.TraceID)
		if err != nil {
			return model.LogEntry{}, err
		}
		entry.TraceID = id
	}
	if strings.TrimSpace(in.SpanID) != "" {
		id, err := model.ParseSpanID(in.SpanID)
		if err != nil {
			return model.LogEntry{}, err
		}
		entry.SpanID = id
	}
	if err := entry.Validate(); err != nil {
		return model.LogEntry{}, err
	}
	return entry, nil
}

func parseSpan(raw []byte, now time.Time) (model.Span, error) {
	var in spanJSON
	if err := json.Unmarshal(raw, &in); err != nil {
		return model.Span{}, err
	}

	traceID, err := model.ParseTraceID(strings.TrimSpace(in.TraceID))
	if err != nil {
		return model.Span{}, err
	}
	spanID, err := model.ParseSpanID(strings.TrimSpace(in.SpanID))
	if err != nil {
		return model.Span{}, err
	}

	var parent model.SpanID
	if strings.TrimSpace(in.ParentSpanID) != "" {
		parent, err = model.ParseSpanID(strings.TrimSpace(in.ParentSpanID))
		if err != nil {
			return model.Span{}, err
		}
	}

	start, err := parseTimestamp(in.StartTime, now)
	if err != nil {
		return model.Span{}, fmt.Errorf("start_time: %w", err)
	}
	endDefault := time.Unix(0, start)
	end, err := parseTimestamp(in.EndTime, endDefault)
	if err != nil {
		return model.Span{}, fmt.Errorf("end_time: %w", err)
	}

	kind := model.SpanKindUnspecified
	if len(bytes.TrimSpace(in.Kind)) > 0 && string(bytes.TrimSpace(in.Kind)) != "null" {
		kind, err = parseKind(in.Kind)
		if err != nil {
			return model.Span{}, err
		}
	}

	status := model.SpanStatusUnset
	statusMessage := in.StatusMessage
	if len(bytes.TrimSpace(in.Status)) > 0 && string(bytes.TrimSpace(in.Status)) != "null" {
		status, statusMessage, err = parseStatus(in.Status, statusMessage)
		if err != nil {
			return model.Span{}, err
		}
	}

	labels, err := parseLabels(in.Labels)
	if err != nil {
		return model.Span{}, err
	}

	events := make([]model.SpanEvent, 0, len(in.Events))
	for i, ev := range in.Events {
		ts, err := parseTimestamp(ev.Timestamp, now)
		if err != nil {
			return model.Span{}, fmt.Errorf("event %d timestamp: %w", i, err)
		}
		events = append(events, model.SpanEvent{
			Timestamp:  ts,
			Name:       ev.Name,
			Attributes: ev.Attributes,
		})
	}

	span := model.Span{
		TraceID:       traceID,
		SpanID:        spanID,
		ParentSpanID:  parent,
		Name:          in.Name,
		Service:       in.Service,
		Kind:          kind,
		StartTime:     start,
		EndTime:       end,
		StatusCode:    status,
		StatusMessage: statusMessage,
		Labels:        labels,
		Attributes:    in.Attributes,
		Events:        events,
	}
	if err := span.Validate(); err != nil {
		return model.Span{}, err
	}
	return span, nil
}

func parseTimestamp(raw json.RawMessage, fallback time.Time) (int64, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return fallback.UnixNano(), nil
	}

	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return 0, err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			return fallback.UnixNano(), nil
		}
		if ts, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return ts.UnixNano(), nil
		}
		if ts, err := time.Parse(time.RFC3339, s); err == nil {
			return ts.UnixNano(), nil
		}
		return 0, fmt.Errorf("invalid timestamp %q", s)
	}

	var n json.Number
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&n); err != nil {
		return 0, fmt.Errorf("invalid timestamp")
	}
	v, err := n.Int64()
	if err != nil {
		return 0, fmt.Errorf("invalid timestamp")
	}
	if v <= 0 {
		return fallback.UnixNano(), nil
	}
	return v, nil
}

func parseSeverity(raw json.RawMessage) (model.Severity, error) {
	trimmed := bytes.TrimSpace(raw)
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return 0, err
		}
		return model.ParseSeverity(s)
	}
	var n int
	if err := json.Unmarshal(trimmed, &n); err != nil {
		return 0, fmt.Errorf("%w: %s", model.ErrInvalidSeverity, trimmed)
	}
	sev := model.Severity(n)
	if !sev.Valid() {
		return 0, fmt.Errorf("%w: %d", model.ErrInvalidSeverity, n)
	}
	return sev, nil
}

func parseKind(raw json.RawMessage) (model.SpanKind, error) {
	trimmed := bytes.TrimSpace(raw)
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return 0, err
		}
		return model.ParseSpanKind(s)
	}
	var n int
	if err := json.Unmarshal(trimmed, &n); err != nil {
		return 0, fmt.Errorf("%w: %s", model.ErrInvalidSpanKind, trimmed)
	}
	kind := model.SpanKind(n)
	if !kind.Valid() {
		return 0, fmt.Errorf("%w: %d", model.ErrInvalidSpanKind, n)
	}
	return kind, nil
}

func parseStatus(raw json.RawMessage, fallbackMessage string) (model.SpanStatusCode, string, error) {
	trimmed := bytes.TrimSpace(raw)
	switch trimmed[0] {
	case '"':
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return 0, fallbackMessage, err
		}
		code, err := model.ParseSpanStatusCode(s)
		return code, fallbackMessage, err
	case '{':
		var obj statusJSON
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return 0, fallbackMessage, err
		}
		code := model.SpanStatusUnset
		var err error
		if len(bytes.TrimSpace(obj.Code)) > 0 && string(bytes.TrimSpace(obj.Code)) != "null" {
			code, err = parseStatusCode(obj.Code)
			if err != nil {
				return 0, fallbackMessage, err
			}
		}
		msg := obj.Message
		if msg == "" {
			msg = fallbackMessage
		}
		return code, msg, nil
	default:
		code, err := parseStatusCode(trimmed)
		return code, fallbackMessage, err
	}
}

func parseStatusCode(raw json.RawMessage) (model.SpanStatusCode, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return model.SpanStatusUnset, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return 0, err
		}
		return model.ParseSpanStatusCode(s)
	}
	var n int
	if err := json.Unmarshal(trimmed, &n); err != nil {
		return 0, fmt.Errorf("%w: %s", model.ErrInvalidSpanStatus, trimmed)
	}
	code := model.SpanStatusCode(n)
	if !code.Valid() {
		return 0, fmt.Errorf("%w: %d", model.ErrInvalidSpanStatus, n)
	}
	return code, nil
}

func parseLabels(raw json.RawMessage) (model.Labels, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil, nil
	}
	switch trimmed[0] {
	case '{':
		var m map[string]string
		if err := json.Unmarshal(trimmed, &m); err != nil {
			return nil, fmt.Errorf("%w: labels: %w", model.ErrInvalidLabel, err)
		}
		labels := make(model.Labels, 0, len(m))
		for k, v := range m {
			labels = append(labels, model.Label{Key: k, Value: v})
		}
		labels = labels.Canonical()
		if err := labels.Validate(); err != nil {
			return nil, err
		}
		return labels, nil
	case '[':
		var items []struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		}
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return nil, fmt.Errorf("%w: labels: %w", model.ErrInvalidLabel, err)
		}
		labels := make(model.Labels, 0, len(items))
		for _, item := range items {
			labels = append(labels, model.Label{Key: item.Key, Value: item.Value})
		}
		labels = labels.Canonical()
		if err := labels.Validate(); err != nil {
			return nil, err
		}
		return labels, nil
	default:
		return nil, fmt.Errorf("%w: labels must be an object or array", model.ErrInvalidLabel)
	}
}
