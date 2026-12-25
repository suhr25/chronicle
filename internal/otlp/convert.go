package otlp

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/suhr25/chronicle/internal/model"
)

const unknownService = "unknown"

// ConvertLogs translates an OTLP logs export request into Chronicle log entries.
func ConvertLogs(req *collogspb.ExportLogsServiceRequest) ([]model.LogEntry, error) {
	return convertLogs(req, time.Now())
}

// ConvertTraces translates an OTLP traces export request into Chronicle spans.
func ConvertTraces(req *coltracepb.ExportTraceServiceRequest) ([]model.Span, error) {
	return convertTraces(req, time.Now())
}

func convertLogs(req *collogspb.ExportLogsServiceRequest, now time.Time) ([]model.LogEntry, error) {
	if req == nil {
		return nil, nil
	}
	var out []model.LogEntry
	for i, rl := range req.ResourceLogs {
		if rl == nil {
			continue
		}
		service := resourceService(rl.Resource)
		resourceAttrs := resourceAttributes(rl.Resource)
		for j, sl := range rl.ScopeLogs {
			if sl == nil {
				continue
			}
			scopeAttrs := scopeAttributes(sl.Scope)
			for k, rec := range sl.LogRecords {
				if rec == nil {
					continue
				}
				entry, err := convertLogRecord(rec, service, resourceAttrs, scopeAttrs, now)
				if err != nil {
					return nil, fmt.Errorf("%w: resource_logs[%d].scope_logs[%d].log_records[%d]: %w", ErrInvalidPayload, i, j, k, err)
				}
				out = append(out, entry)
			}
		}
	}
	return out, nil
}

func convertTraces(req *coltracepb.ExportTraceServiceRequest, now time.Time) ([]model.Span, error) {
	if req == nil {
		return nil, nil
	}
	var out []model.Span
	for i, rs := range req.ResourceSpans {
		if rs == nil {
			continue
		}
		service := resourceService(rs.Resource)
		resourceAttrs := resourceAttributes(rs.Resource)
		for j, ss := range rs.ScopeSpans {
			if ss == nil {
				continue
			}
			scopeAttrs := scopeAttributes(ss.Scope)
			for k, sp := range ss.Spans {
				if sp == nil {
					continue
				}
				span, err := convertSpan(sp, service, resourceAttrs, scopeAttrs, now)
				if err != nil {
					return nil, fmt.Errorf("%w: resource_spans[%d].scope_spans[%d].spans[%d]: %w", ErrInvalidPayload, i, j, k, err)
				}
				out = append(out, span)
			}
		}
	}
	return out, nil
}

func convertLogRecord(rec *logspb.LogRecord, service string, resourceAttrs, scopeAttrs []*commonpb.KeyValue, now time.Time) (model.LogEntry, error) {
	labels, attrs := mergeAttributes(resourceAttrs, scopeAttrs, rec.Attributes)
	ts, observed := logTimestamps(rec.TimeUnixNano, rec.ObservedTimeUnixNano, now)
	entry := model.LogEntry{
		Timestamp:         ts,
		ObservedTimestamp: observed,
		Severity:          mapSeverity(rec.SeverityNumber, rec.SeverityText),
		Service:           service,
		Body:              anyValueString(rec.Body),
		TraceID:           copyTraceID(rec.TraceId),
		SpanID:            copySpanID(rec.SpanId),
		Labels:            labels,
		Attributes:        attrs,
	}
	if entry.TraceID.IsZero() {
		entry.SpanID = model.SpanID{}
	}
	if err := entry.Validate(); err != nil {
		return model.LogEntry{}, err
	}
	return entry, nil
}

func convertSpan(sp *tracepb.Span, service string, resourceAttrs, scopeAttrs []*commonpb.KeyValue, now time.Time) (model.Span, error) {
	labels, attrs := mergeAttributes(resourceAttrs, scopeAttrs, sp.Attributes)
	start := unixNano(sp.StartTimeUnixNano)
	if start <= 0 {
		start = now.UnixNano()
	}
	end := unixNano(sp.EndTimeUnixNano)
	if end <= 0 {
		end = start
	}
	statusCode, statusMessage := mapStatus(sp.Status)
	span := model.Span{
		TraceID:       copyTraceID(sp.TraceId),
		SpanID:        copySpanID(sp.SpanId),
		ParentSpanID:  copySpanID(sp.ParentSpanId),
		Name:          strings.TrimSpace(sp.Name),
		Service:       service,
		Kind:          mapSpanKind(sp.Kind),
		StartTime:     start,
		EndTime:       end,
		StatusCode:    statusCode,
		StatusMessage: statusMessage,
		Labels:        labels,
		Attributes:    attrs,
		Events:        convertEvents(sp.Events),
	}
	if err := span.Validate(); err != nil {
		return model.Span{}, err
	}
	return span, nil
}

func convertEvents(events []*tracepb.Span_Event) []model.SpanEvent {
	if len(events) == 0 {
		return nil
	}
	out := make([]model.SpanEvent, 0, len(events))
	for _, ev := range events {
		if ev == nil {
			continue
		}
		name := strings.TrimSpace(ev.Name)
		if name == "" {
			continue
		}
		ts := unixNano(ev.TimeUnixNano)
		if ts < 0 {
			ts = 0
		}
		out = append(out, model.SpanEvent{
			Timestamp:  ts,
			Name:       name,
			Attributes: attributeMap(ev.Attributes),
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func resourceService(res *resourcepb.Resource) string {
	if res == nil {
		return unknownService
	}
	for _, kv := range res.Attributes {
		if kv == nil || kv.Key != "service.name" {
			continue
		}
		name := strings.TrimSpace(anyValueString(kv.Value))
		if name != "" {
			return name
		}
	}
	return unknownService
}

func resourceAttributes(res *resourcepb.Resource) []*commonpb.KeyValue {
	if res == nil {
		return nil
	}
	return res.Attributes
}

func scopeAttributes(scope *commonpb.InstrumentationScope) []*commonpb.KeyValue {
	if scope == nil {
		return nil
	}
	return scope.Attributes
}

func mergeAttributes(groups ...[]*commonpb.KeyValue) (model.Labels, map[string]string) {
	attrs := make(map[string]string)
	var labels model.Labels
	for _, group := range groups {
		for _, kv := range group {
			if kv == nil {
				continue
			}
			key := strings.TrimSpace(kv.Key)
			if key == "" {
				continue
			}
			value := anyValueString(kv.Value)
			attrs[key] = value
			labels = append(labels, model.Label{Key: key, Value: value})
		}
	}
	if len(attrs) == 0 {
		return nil, nil
	}
	return labels.Canonical(), attrs
}

func attributeMap(kvs []*commonpb.KeyValue) map[string]string {
	if len(kvs) == 0 {
		return nil
	}
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		if kv == nil {
			continue
		}
		key := strings.TrimSpace(kv.Key)
		if key == "" {
			continue
		}
		out[key] = anyValueString(kv.Value)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func mapSeverity(num logspb.SeverityNumber, text string) model.Severity {
	switch n := int32(num); {
	case n >= 1 && n <= 4:
		return model.SeverityTrace
	case n >= 5 && n <= 8:
		return model.SeverityDebug
	case n >= 9 && n <= 12:
		return model.SeverityInfo
	case n >= 13 && n <= 16:
		return model.SeverityWarn
	case n >= 17 && n <= 20:
		return model.SeverityError
	case n >= 21 && n <= 24:
		return model.SeverityFatal
	}
	if parsed, err := model.ParseSeverity(text); err == nil {
		return parsed
	}
	return model.SeverityInfo
}

func mapSpanKind(kind tracepb.Span_SpanKind) model.SpanKind {
	mapped := model.SpanKind(kind)
	if mapped.Valid() {
		return mapped
	}
	return model.SpanKindUnspecified
}

func mapStatus(status *tracepb.Status) (model.SpanStatusCode, string) {
	if status == nil {
		return model.SpanStatusUnset, ""
	}
	code := model.SpanStatusCode(status.Code)
	if !code.Valid() {
		code = model.SpanStatusUnset
	}
	return code, status.Message
}

func logTimestamps(timeNano, observedNano uint64, now time.Time) (int64, int64) {
	observed := unixNano(observedNano)
	ts := unixNano(timeNano)
	if ts <= 0 {
		ts = observed
	}
	if ts <= 0 {
		ts = now.UnixNano()
	}
	if observed < 0 {
		observed = 0
	}
	return ts, observed
}

func unixNano(v uint64) int64 {
	if v == 0 || v > uint64(math.MaxInt64) {
		return 0
	}
	return int64(v)
}

func copyTraceID(src []byte) model.TraceID {
	var id model.TraceID
	if len(src) == len(id) {
		copy(id[:], src)
	}
	return id
}

func copySpanID(src []byte) model.SpanID {
	var id model.SpanID
	if len(src) == len(id) {
		copy(id[:], src)
	}
	return id
}

func anyValueString(v *commonpb.AnyValue) string {
	if v == nil || v.Value == nil {
		return ""
	}
	switch val := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return val.StringValue
	case *commonpb.AnyValue_BoolValue:
		return strconv.FormatBool(val.BoolValue)
	case *commonpb.AnyValue_IntValue:
		return strconv.FormatInt(val.IntValue, 10)
	case *commonpb.AnyValue_DoubleValue:
		return strconv.FormatFloat(val.DoubleValue, 'g', -1, 64)
	case *commonpb.AnyValue_BytesValue:
		return bytesString(val.BytesValue)
	case *commonpb.AnyValue_ArrayValue:
		return arrayString(val.ArrayValue)
	case *commonpb.AnyValue_KvlistValue:
		return kvlistString(val.KvlistValue)
	default:
		return ""
	}
}

func bytesString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	if utf8.Valid(b) {
		return string(b)
	}
	return hex.EncodeToString(b)
}

func arrayString(arr *commonpb.ArrayValue) string {
	if arr == nil {
		return "[]"
	}
	values := make([]any, 0, len(arr.Values))
	for _, item := range arr.Values {
		values = append(values, anyValueJSON(item))
	}
	encoded, err := json.Marshal(values)
	if err != nil {
		return "[]"
	}
	return string(encoded)
}

func kvlistString(list *commonpb.KeyValueList) string {
	if list == nil {
		return "{}"
	}
	values := make(map[string]any, len(list.Values))
	for _, kv := range list.Values {
		if kv == nil {
			continue
		}
		key := strings.TrimSpace(kv.Key)
		if key == "" {
			continue
		}
		values[key] = anyValueJSON(kv.Value)
	}
	encoded, err := json.Marshal(values)
	if err != nil {
		return "{}"
	}
	return string(encoded)
}

func anyValueJSON(v *commonpb.AnyValue) any {
	if v == nil || v.Value == nil {
		return nil
	}
	switch val := v.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return val.StringValue
	case *commonpb.AnyValue_BoolValue:
		return val.BoolValue
	case *commonpb.AnyValue_IntValue:
		return val.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return val.DoubleValue
	case *commonpb.AnyValue_BytesValue:
		return bytesString(val.BytesValue)
	case *commonpb.AnyValue_ArrayValue:
		if val.ArrayValue == nil {
			return []any{}
		}
		out := make([]any, 0, len(val.ArrayValue.Values))
		for _, item := range val.ArrayValue.Values {
			out = append(out, anyValueJSON(item))
		}
		return out
	case *commonpb.AnyValue_KvlistValue:
		if val.KvlistValue == nil {
			return map[string]any{}
		}
		out := make(map[string]any, len(val.KvlistValue.Values))
		for _, kv := range val.KvlistValue.Values {
			if kv == nil {
				continue
			}
			key := strings.TrimSpace(kv.Key)
			if key == "" {
				continue
			}
			out[key] = anyValueJSON(kv.Value)
		}
		return out
	default:
		return nil
	}
}
