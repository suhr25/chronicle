package loadgen

import (
	"encoding/json"
	"sort"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/suhr25/chronicle/internal/model"
)

type jsonLogBatch struct {
	Logs []jsonLog `json:"logs"`
}

type jsonSpanBatch struct {
	Spans []jsonSpan `json:"spans"`
}

type jsonLog struct {
	Timestamp         int64             `json:"timestamp"`
	ObservedTimestamp int64             `json:"observed_timestamp"`
	Severity          string            `json:"severity"`
	Service           string            `json:"service"`
	Body              string            `json:"body"`
	TraceID           string            `json:"trace_id,omitempty"`
	SpanID            string            `json:"span_id,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	Attributes        map[string]string `json:"attributes,omitempty"`
}

type jsonSpan struct {
	TraceID       string            `json:"trace_id"`
	SpanID        string            `json:"span_id"`
	ParentSpanID  string            `json:"parent_span_id,omitempty"`
	Service       string            `json:"service"`
	Name          string            `json:"name"`
	Kind          string            `json:"kind"`
	StartTime     int64             `json:"start_time"`
	EndTime       int64             `json:"end_time"`
	Status        jsonSpanStatus    `json:"status"`
	StatusMessage string            `json:"status_message,omitempty"`
	Labels        map[string]string `json:"labels,omitempty"`
	Attributes    map[string]string `json:"attributes,omitempty"`
}

type jsonSpanStatus struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
}

func encodeJSONLogs(logs []model.LogEntry) ([]byte, error) {
	payload := jsonLogBatch{Logs: make([]jsonLog, 0, len(logs))}
	for i := range logs {
		entry := logs[i]
		item := jsonLog{
			Timestamp:         entry.Timestamp,
			ObservedTimestamp: entry.ObservedTimestamp,
			Severity:          entry.Severity.String(),
			Service:           entry.Service,
			Body:              entry.Body,
			Labels:            labelsMap(entry.Labels),
			Attributes:        cloneAttrs(entry.Attributes),
		}
		if !entry.TraceID.IsZero() {
			item.TraceID = entry.TraceID.String()
		}
		if !entry.SpanID.IsZero() {
			item.SpanID = entry.SpanID.String()
		}
		payload.Logs = append(payload.Logs, item)
	}
	return json.Marshal(payload)
}

func encodeJSONSpans(spans []model.Span) ([]byte, error) {
	payload := jsonSpanBatch{Spans: make([]jsonSpan, 0, len(spans))}
	for i := range spans {
		span := spans[i]
		item := jsonSpan{
			TraceID:       span.TraceID.String(),
			SpanID:        span.SpanID.String(),
			Service:       span.Service,
			Name:          span.Name,
			Kind:          span.Kind.String(),
			StartTime:     span.StartTime,
			EndTime:       span.EndTime,
			Status:        jsonSpanStatus{Code: span.StatusCode.String(), Message: span.StatusMessage},
			StatusMessage: span.StatusMessage,
			Labels:        labelsMap(span.Labels),
			Attributes:    cloneAttrs(span.Attributes),
		}
		if !span.ParentSpanID.IsZero() {
			item.ParentSpanID = span.ParentSpanID.String()
		}
		payload.Spans = append(payload.Spans, item)
	}
	return json.Marshal(payload)
}

func encodeOTLPLogs(logs []model.LogEntry) *collogspb.ExportLogsServiceRequest {
	grouped := groupLogsByService(logs)
	req := &collogspb.ExportLogsServiceRequest{
		ResourceLogs: make([]*logspb.ResourceLogs, 0, len(grouped)),
	}
	for _, service := range sortedKeys(grouped) {
		records := grouped[service]
		otlpRecords := make([]*logspb.LogRecord, 0, len(records))
		for i := range records {
			otlpRecords = append(otlpRecords, otlpLogRecord(records[i]))
		}
		req.ResourceLogs = append(req.ResourceLogs, &logspb.ResourceLogs{
			Resource: resourceFor(service, records[0].Labels),
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope:      &commonpb.InstrumentationScope{Name: "chronicle-loadgen"},
				LogRecords: otlpRecords,
			}},
		})
	}
	return req
}

func encodeOTLPSpans(spans []model.Span) *coltracepb.ExportTraceServiceRequest {
	grouped := groupSpansByService(spans)
	req := &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: make([]*tracepb.ResourceSpans, 0, len(grouped)),
	}
	for _, service := range sortedKeys(grouped) {
		records := grouped[service]
		otlpSpans := make([]*tracepb.Span, 0, len(records))
		for i := range records {
			otlpSpans = append(otlpSpans, otlpSpan(records[i]))
		}
		req.ResourceSpans = append(req.ResourceSpans, &tracepb.ResourceSpans{
			Resource: resourceFor(service, records[0].Labels),
			ScopeSpans: []*tracepb.ScopeSpans{{
				Scope: &commonpb.InstrumentationScope{Name: "chronicle-loadgen"},
				Spans: otlpSpans,
			}},
		})
	}
	return req
}

func otlpLogRecord(entry model.LogEntry) *logspb.LogRecord {
	rec := &logspb.LogRecord{
		TimeUnixNano:         uint64(entry.Timestamp),
		ObservedTimeUnixNano: uint64(entry.ObservedTimestamp),
		SeverityNumber:       otlpSeverity(entry.Severity),
		SeverityText:         entry.Severity.String(),
		Body:                 stringValue(entry.Body),
		Attributes:           kvList(entry.Labels, entry.Attributes),
	}
	if !entry.TraceID.IsZero() {
		rec.TraceId = append([]byte(nil), entry.TraceID[:]...)
	}
	if !entry.SpanID.IsZero() {
		rec.SpanId = append([]byte(nil), entry.SpanID[:]...)
	}
	return rec
}

func otlpSpan(span model.Span) *tracepb.Span {
	out := &tracepb.Span{
		TraceId:           append([]byte(nil), span.TraceID[:]...),
		SpanId:            append([]byte(nil), span.SpanID[:]...),
		Name:              span.Name,
		Kind:              tracepb.Span_SpanKind(span.Kind),
		StartTimeUnixNano: uint64(span.StartTime),
		EndTimeUnixNano:   uint64(span.EndTime),
		Attributes:        kvList(span.Labels, span.Attributes),
		Status: &tracepb.Status{
			Code:    tracepb.Status_StatusCode(span.StatusCode),
			Message: span.StatusMessage,
		},
	}
	if !span.ParentSpanID.IsZero() {
		out.ParentSpanId = append([]byte(nil), span.ParentSpanID[:]...)
	}
	return out
}

func resourceFor(service string, labels model.Labels) *resourcepb.Resource {
	attrs := []*commonpb.KeyValue{kvString("service.name", service)}
	if env, ok := labels.Get("env"); ok {
		attrs = append(attrs, kvString("env", env))
	}
	return &resourcepb.Resource{Attributes: attrs}
}

func kvList(labels model.Labels, attrs map[string]string) []*commonpb.KeyValue {
	merged := make(map[string]string, len(labels)+len(attrs))
	for _, lab := range labels {
		merged[lab.Key] = lab.Value
	}
	for k, v := range attrs {
		merged[k] = v
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]*commonpb.KeyValue, 0, len(keys))
	for _, k := range keys {
		out = append(out, kvString(k, merged[k]))
	}
	return out
}

func kvString(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: stringValue(value)}
}

func stringValue(v string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}
}

func otlpSeverity(sev model.Severity) logspb.SeverityNumber {
	switch sev {
	case model.SeverityTrace:
		return logspb.SeverityNumber_SEVERITY_NUMBER_TRACE
	case model.SeverityDebug:
		return logspb.SeverityNumber_SEVERITY_NUMBER_DEBUG
	case model.SeverityInfo:
		return logspb.SeverityNumber_SEVERITY_NUMBER_INFO
	case model.SeverityWarn:
		return logspb.SeverityNumber_SEVERITY_NUMBER_WARN
	case model.SeverityError:
		return logspb.SeverityNumber_SEVERITY_NUMBER_ERROR
	case model.SeverityFatal:
		return logspb.SeverityNumber_SEVERITY_NUMBER_FATAL
	default:
		return logspb.SeverityNumber_SEVERITY_NUMBER_INFO
	}
}

func groupLogsByService(logs []model.LogEntry) map[string][]model.LogEntry {
	out := make(map[string][]model.LogEntry)
	for i := range logs {
		out[logs[i].Service] = append(out[logs[i].Service], logs[i])
	}
	return out
}

func groupSpansByService(spans []model.Span) map[string][]model.Span {
	out := make(map[string][]model.Span)
	for i := range spans {
		out[spans[i].Service] = append(out[spans[i].Service], spans[i])
	}
	return out
}

func sortedKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func labelsMap(labels model.Labels) map[string]string {
	if len(labels) == 0 {
		return nil
	}
	out := make(map[string]string, len(labels))
	for _, lab := range labels.Canonical() {
		out[lab.Key] = lab.Value
	}
	return out
}

func chunkLogs(logs []model.LogEntry, size int) [][]model.LogEntry {
	if size <= 0 {
		size = maxExportRecords
	}
	if len(logs) == 0 {
		return nil
	}
	out := make([][]model.LogEntry, 0, (len(logs)+size-1)/size)
	for start := 0; start < len(logs); start += size {
		end := start + size
		if end > len(logs) {
			end = len(logs)
		}
		out = append(out, logs[start:end])
	}
	return out
}

func chunkSpans(spans []model.Span, size int) [][]model.Span {
	if size <= 0 {
		size = maxExportRecords
	}
	if len(spans) == 0 {
		return nil
	}
	out := make([][]model.Span, 0, (len(spans)+size-1)/size)
	for start := 0; start < len(spans); start += size {
		end := start + size
		if end > len(spans) {
			end = len(spans)
		}
		out = append(out, spans[start:end])
	}
	return out
}
