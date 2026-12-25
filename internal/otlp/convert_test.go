package otlp

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/suhr25/chronicle/internal/model"
)

func TestConvertLogsAttributesSeveritiesAndBody(t *testing.T) {
	t.Parallel()

	traceID := mustTraceID(t, "4bf92f3577b34da6a3ce929d0e0e4736")
	spanID := mustSpanID(t, "00f067aa0ba902b7")
	now := time.Unix(0, 1_700_000_000_000_000_000)

	req := &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				kvString("service.name", "checkout"),
				kvString("env", "prod"),
				kvInt("resource.int", 7),
			}},
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope: &commonpb.InstrumentationScope{
					Name: "lib",
					Attributes: []*commonpb.KeyValue{
						kvString("scope", "otel"),
						kvBool("resource.int", true),
					},
				},
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano:         1_700_000_000_000_000_100,
					ObservedTimeUnixNano: 1_700_000_000_000_000_200,
					SeverityNumber:       logspb.SeverityNumber_SEVERITY_NUMBER_ERROR2,
					SeverityText:         "ERROR",
					Body:                 kvlistBody(),
					TraceId:              traceID[:],
					SpanId:               spanID[:],
					Attributes: []*commonpb.KeyValue{
						kvDouble("latency", 1.5),
						kvBytes("raw", []byte("ok")),
						kvArray("tags", stringValue("a"), intValue(2)),
						{Key: "", Value: stringValue("skip")},
					},
				}},
			}},
		}},
	}

	entries, err := convertLogs(req, now)
	if err != nil {
		t.Fatalf("convertLogs: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
	got := entries[0]
	if got.Service != "checkout" {
		t.Fatalf("service = %q", got.Service)
	}
	if got.Severity != model.SeverityError {
		t.Fatalf("severity = %s", got.Severity)
	}
	if got.Timestamp != 1_700_000_000_000_000_100 || got.ObservedTimestamp != 1_700_000_000_000_000_200 {
		t.Fatalf("timestamps = %d %d", got.Timestamp, got.ObservedTimestamp)
	}
	if got.TraceID != traceID || got.SpanID != spanID {
		t.Fatalf("ids = %s %s", got.TraceID, got.SpanID)
	}
	if !strings.Contains(got.Body, `"ready"`) {
		t.Fatalf("body = %q", got.Body)
	}
	if v, ok := got.Labels.Get("env"); !ok || v != "prod" {
		t.Fatalf("env label = %q %v", v, ok)
	}
	if v, ok := got.Labels.Get("scope"); !ok || v != "otel" {
		t.Fatalf("scope label = %q %v", v, ok)
	}
	if v, ok := got.Labels.Get("resource.int"); !ok || v != "true" {
		t.Fatalf("scope should override resource, got %q", v)
	}
	if v, ok := got.Labels.Get("latency"); !ok || v != "1.5" {
		t.Fatalf("latency = %q", v)
	}
	if v, ok := got.Labels.Get("raw"); !ok || v != "ok" {
		t.Fatalf("raw = %q", v)
	}
	if v, ok := got.Labels.Get("tags"); !ok || v != `["a",2]` {
		t.Fatalf("tags = %q", v)
	}
}

func TestConvertLogsSeverityTextAndMissingFields(t *testing.T) {
	t.Parallel()

	now := time.Unix(0, 1_700_000_000_000_000_000)
	req := &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{
			nil,
			{
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{
						nil,
						{
							SeverityText: "warning",
							Body:         stringValue("from-text"),
						},
						{
							SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_FATAL4,
							Body:           intValue(42),
						},
						{
							ObservedTimeUnixNano: 1_700_000_000_000_000_050,
							Body:                 boolValue(true),
						},
						{
							Body: bytesValue([]byte{0xff, 0xfe}),
						},
					},
				}},
			},
		},
	}

	entries, err := convertLogs(req, now)
	if err != nil {
		t.Fatalf("convertLogs: %v", err)
	}
	if len(entries) != 4 {
		t.Fatalf("entries = %d, want 4", len(entries))
	}
	if entries[0].Service != unknownService || entries[0].Severity != model.SeverityWarn || entries[0].Body != "from-text" {
		t.Fatalf("text severity entry = %+v", entries[0])
	}
	if entries[0].Timestamp != now.UnixNano() {
		t.Fatalf("missing timestamp fallback = %d, want %d", entries[0].Timestamp, now.UnixNano())
	}
	if entries[1].Severity != model.SeverityFatal || entries[1].Body != "42" {
		t.Fatalf("fatal entry = %+v", entries[1])
	}
	if entries[2].Timestamp != 1_700_000_000_000_000_050 || entries[2].Body != "true" {
		t.Fatalf("observed fallback = %+v", entries[2])
	}
	if entries[3].Body != hex.EncodeToString([]byte{0xff, 0xfe}) {
		t.Fatalf("invalid utf-8 body = %q", entries[3].Body)
	}
}

func TestConvertLogsSeverityNumbers(t *testing.T) {
	t.Parallel()

	cases := []struct {
		num  logspb.SeverityNumber
		want model.Severity
	}{
		{1, model.SeverityTrace},
		{4, model.SeverityTrace},
		{5, model.SeverityDebug},
		{8, model.SeverityDebug},
		{9, model.SeverityInfo},
		{12, model.SeverityInfo},
		{13, model.SeverityWarn},
		{16, model.SeverityWarn},
		{17, model.SeverityError},
		{20, model.SeverityError},
		{21, model.SeverityFatal},
		{24, model.SeverityFatal},
	}
	for _, tc := range cases {
		if got := mapSeverity(tc.num, ""); got != tc.want {
			t.Fatalf("severity %d = %s, want %s", tc.num, got, tc.want)
		}
	}
	if got := mapSeverity(0, "debug"); got != model.SeverityDebug {
		t.Fatalf("text fallback = %s", got)
	}
	if got := mapSeverity(0, ""); got != model.SeverityInfo {
		t.Fatalf("default severity = %s", got)
	}
}

func TestConvertTracesKindsStatusesAndEvents(t *testing.T) {
	t.Parallel()

	traceID := mustTraceID(t, "4bf92f3577b34da6a3ce929d0e0e4736")
	spanID := mustSpanID(t, "00f067aa0ba902b7")
	parentID := mustSpanID(t, "00f067aa0ba902b8")
	now := time.Unix(0, 1_700_000_000_000_000_000)

	req := &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				kvString("service.name", "payments"),
				kvString("region", "iad"),
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Scope: &commonpb.InstrumentationScope{Attributes: []*commonpb.KeyValue{
					kvString("lib", "otel"),
				}},
				Spans: []*tracepb.Span{{
					TraceId:           traceID[:],
					SpanId:            spanID[:],
					ParentSpanId:      parentID[:],
					Name:              "charge",
					Kind:              tracepb.Span_SPAN_KIND_CLIENT,
					StartTimeUnixNano: 1_700_000_000_000_000_100,
					EndTimeUnixNano:   1_700_000_000_000_000_250,
					Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "declined"},
					Attributes:        []*commonpb.KeyValue{kvString("http.method", "POST")},
					Events: []*tracepb.Span_Event{
						{TimeUnixNano: 1_700_000_000_000_000_150, Name: "retry", Attributes: []*commonpb.KeyValue{kvInt("attempt", 2)}},
						{Name: ""},
						nil,
					},
				}},
			}},
		}},
	}

	spans, err := convertTraces(req, now)
	if err != nil {
		t.Fatalf("convertTraces: %v", err)
	}
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	got := spans[0]
	if got.Service != "payments" || got.Name != "charge" {
		t.Fatalf("span identity = %+v", got)
	}
	if got.Kind != model.SpanKindClient || got.StatusCode != model.SpanStatusError || got.StatusMessage != "declined" {
		t.Fatalf("kind/status = %+v", got)
	}
	if got.TraceID != traceID || got.SpanID != spanID || got.ParentSpanID != parentID {
		t.Fatalf("ids = %+v", got)
	}
	if got.StartTime != 1_700_000_000_000_000_100 || got.EndTime != 1_700_000_000_000_000_250 {
		t.Fatalf("times = %d %d", got.StartTime, got.EndTime)
	}
	if v, ok := got.Labels.Get("region"); !ok || v != "iad" {
		t.Fatalf("region = %q", v)
	}
	if v, ok := got.Labels.Get("lib"); !ok || v != "otel" {
		t.Fatalf("lib = %q", v)
	}
	if v, ok := got.Labels.Get("http.method"); !ok || v != "POST" {
		t.Fatalf("http.method = %q", v)
	}
	if len(got.Events) != 1 || got.Events[0].Name != "retry" || got.Events[0].Attributes["attempt"] != "2" {
		t.Fatalf("events = %+v", got.Events)
	}
}

func TestConvertTracesMissingFieldsAndKinds(t *testing.T) {
	t.Parallel()

	traceID := mustTraceID(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	spanID := mustSpanID(t, "bbbbbbbbbbbbbbbb")
	now := time.Unix(0, 1_700_000_000_000_000_000)

	req := &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{
			nil,
			{
				ScopeSpans: []*tracepb.ScopeSpans{{
					Spans: []*tracepb.Span{
						nil,
						{
							TraceId: traceID[:],
							SpanId:  spanID[:],
							Name:    "root",
							Kind:    tracepb.Span_SPAN_KIND_UNSPECIFIED,
						},
					},
				}},
			},
		},
	}
	spans, err := convertTraces(req, now)
	if err != nil {
		t.Fatalf("convertTraces: %v", err)
	}
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	got := spans[0]
	if got.Service != unknownService {
		t.Fatalf("service = %q", got.Service)
	}
	if got.Kind != model.SpanKindUnspecified || got.StatusCode != model.SpanStatusUnset {
		t.Fatalf("defaults = %+v", got)
	}
	if got.StartTime != now.UnixNano() || got.EndTime != now.UnixNano() {
		t.Fatalf("missing times = %d %d", got.StartTime, got.EndTime)
	}
	if !got.ParentSpanID.IsZero() {
		t.Fatalf("parent = %s", got.ParentSpanID)
	}

	kinds := []tracepb.Span_SpanKind{
		tracepb.Span_SPAN_KIND_INTERNAL,
		tracepb.Span_SPAN_KIND_SERVER,
		tracepb.Span_SPAN_KIND_CLIENT,
		tracepb.Span_SPAN_KIND_PRODUCER,
		tracepb.Span_SPAN_KIND_CONSUMER,
	}
	want := []model.SpanKind{
		model.SpanKindInternal,
		model.SpanKindServer,
		model.SpanKindClient,
		model.SpanKindProducer,
		model.SpanKindConsumer,
	}
	for i, kind := range kinds {
		if got := mapSpanKind(kind); got != want[i] {
			t.Fatalf("kind %v = %s, want %s", kind, got, want[i])
		}
	}
	if got := mapSpanKind(tracepb.Span_SpanKind(99)); got != model.SpanKindUnspecified {
		t.Fatalf("unknown kind = %s", got)
	}

	okCode, _ := mapStatus(&tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK})
	if okCode != model.SpanStatusOk {
		t.Fatalf("ok status = %s", okCode)
	}
}

func TestConvertRejectsInvalidSpan(t *testing.T) {
	t.Parallel()

	req := &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					Name: "missing-ids",
				}},
			}},
		}},
	}
	if _, err := ConvertTraces(req); err == nil {
		t.Fatal("expected invalid span error")
	}
}

func TestConvertNilRequests(t *testing.T) {
	t.Parallel()

	logs, err := ConvertLogs(nil)
	if err != nil || logs != nil {
		t.Fatalf("nil logs = %v %v", logs, err)
	}
	spans, err := ConvertTraces(nil)
	if err != nil || spans != nil {
		t.Fatalf("nil traces = %v %v", spans, err)
	}
}

func kvString(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: stringValue(value)}
}

func kvInt(key string, value int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: intValue(value)}
}

func kvBool(key string, value bool) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: boolValue(value)}
}

func kvDouble(key string, value float64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: value}}}
}

func kvBytes(key string, value []byte) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: bytesValue(value)}
}

func kvArray(key string, values ...*commonpb.AnyValue) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: values}}}}
}

func stringValue(v string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}
}

func intValue(v int64) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v}}
}

func boolValue(v bool) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: v}}
}

func bytesValue(v []byte) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: v}}
}

func kvlistBody() *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{
		Values: []*commonpb.KeyValue{kvString("msg", "ready")},
	}}}
}

func mustTraceID(t *testing.T, hexID string) model.TraceID {
	t.Helper()
	id, err := model.ParseTraceID(hexID)
	if err != nil {
		t.Fatalf("ParseTraceID: %v", err)
	}
	return id
}

func mustSpanID(t *testing.T, hexID string) model.SpanID {
	t.Helper()
	id, err := model.ParseSpanID(hexID)
	if err != nil {
		t.Fatalf("ParseSpanID: %v", err)
	}
	return id
}
