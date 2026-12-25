package otlp

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/suhr25/chronicle/internal/ingest"
	"github.com/suhr25/chronicle/internal/model"
)

func TestHTTPLogsProtobufAndJSON(t *testing.T) {
	t.Parallel()

	ing, writer := startTestIngester(t, ingest.Config{FlushInterval: 10 * time.Millisecond})
	srv := httptest.NewServer(NewReceiver(ing).Handler())
	t.Cleanup(srv.Close)

	req := sampleLogsRequest("http-proto")
	resp := postOTLP(t, srv.URL+"/v1/otlp/logs", contentTypeProtobuf, "", mustMarshal(t, req))
	assertOTLPOK(t, resp)
	_ = resp.Body.Close()

	jsonReq := sampleLogsRequest("http-json")
	jsonBody, err := protojson.Marshal(jsonReq)
	if err != nil {
		t.Fatalf("protojson: %v", err)
	}
	resp = postOTLP(t, srv.URL+"/v1/otlp/logs", contentTypeJSON, "", jsonBody)
	assertOTLPJSONOK(t, resp)
	_ = resp.Body.Close()

	writer.mu.Lock()
	defer writer.mu.Unlock()
	if len(writer.logs) != 2 {
		t.Fatalf("stored logs = %d, want 2", len(writer.logs))
	}
	if writer.logs[0].Body != "http-proto" || writer.logs[1].Body != "http-json" {
		t.Fatalf("bodies = %q %q", writer.logs[0].Body, writer.logs[1].Body)
	}
}

func TestHTTPTracesProtobufJSONAndStandardPath(t *testing.T) {
	t.Parallel()

	ing, writer := startTestIngester(t, ingest.Config{FlushInterval: 10 * time.Millisecond})
	srv := httptest.NewServer(NewReceiver(ing).Handler())
	t.Cleanup(srv.Close)

	req := sampleTracesRequest("charge")
	resp := postOTLP(t, srv.URL+"/v1/otlp/traces", contentTypeProtobuf, "", mustMarshal(t, req))
	assertOTLPOK(t, resp)
	_ = resp.Body.Close()

	jsonBody, err := protojson.Marshal(sampleTracesRequest("refund"))
	if err != nil {
		t.Fatalf("protojson: %v", err)
	}
	resp = postOTLP(t, srv.URL+"/v1/traces", contentTypeJSON, "", jsonBody)
	assertOTLPJSONOK(t, resp)
	_ = resp.Body.Close()

	writer.mu.Lock()
	defer writer.mu.Unlock()
	if len(writer.spans) != 2 {
		t.Fatalf("stored spans = %d, want 2", len(writer.spans))
	}
	if writer.spans[0].Name != "charge" || writer.spans[1].Name != "refund" {
		t.Fatalf("names = %q %q", writer.spans[0].Name, writer.spans[1].Name)
	}
}

func TestHTTPGzipAndZstd(t *testing.T) {
	t.Parallel()

	ing, writer := startTestIngester(t, ingest.Config{FlushInterval: 10 * time.Millisecond})
	srv := httptest.NewServer(NewReceiver(ing).Handler())
	t.Cleanup(srv.Close)

	payload := mustMarshal(t, sampleLogsRequest("compressed"))
	resp := postOTLP(t, srv.URL+"/v1/otlp/logs", contentTypeProtobuf, "gzip", gzipBytes(t, payload))
	assertOTLPOK(t, resp)
	_ = resp.Body.Close()

	resp = postOTLP(t, srv.URL+"/v1/otlp/logs", contentTypeProtobuf, "zstd", zstdBytes(t, payload))
	assertOTLPOK(t, resp)
	_ = resp.Body.Close()

	writer.mu.Lock()
	defer writer.mu.Unlock()
	if len(writer.logs) != 2 {
		t.Fatalf("stored logs = %d, want 2", len(writer.logs))
	}
}

func TestHTTPBackpressureReturns429(t *testing.T) {
	t.Parallel()

	ing, _ := startTestIngester(t, ingest.Config{
		RateLimitPerSec: 1,
		RateLimitBurst:  1,
		FlushInterval:   10 * time.Millisecond,
	})
	srv := httptest.NewServer(NewReceiver(ing).Handler())
	t.Cleanup(srv.Close)

	payload := mustMarshal(t, sampleLogsRequest("one"))
	resp := postOTLP(t, srv.URL+"/v1/otlp/logs", contentTypeProtobuf, "", payload)
	assertOTLPOK(t, resp)
	_ = resp.Body.Close()

	resp = postOTLP(t, srv.URL+"/v1/otlp/logs", contentTypeProtobuf, "", payload)
	if resp.StatusCode != http.StatusTooManyRequests {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 429; body=%s", resp.StatusCode, body)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header")
	}
	_ = resp.Body.Close()
}

func TestHTTPRejectsMalformedAndUnsupported(t *testing.T) {
	t.Parallel()

	ing, _ := startTestIngester(t, ingest.Config{FlushInterval: 10 * time.Millisecond, MaxBodyBytes: 256})
	srv := httptest.NewServer(NewReceiver(ing).Handler())
	t.Cleanup(srv.Close)

	resp := postOTLP(t, srv.URL+"/v1/otlp/logs", contentTypeProtobuf, "", []byte("not-proto"))
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed status = %d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	resp = postOTLP(t, srv.URL+"/v1/otlp/logs", "text/plain", "", []byte("x"))
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("media status = %d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	resp = postOTLP(t, srv.URL+"/v1/otlp/logs", contentTypeProtobuf, "br", mustMarshal(t, sampleLogsRequest("x")))
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("encoding status = %d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	resp = postOTLP(t, srv.URL+"/v1/otlp/logs", contentTypeProtobuf, "", bytes.Repeat([]byte("a"), 512))
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize status = %d", resp.StatusCode)
	}
	_ = resp.Body.Close()
}

func TestHTTPDoesNotCollideWithJSONIngest(t *testing.T) {
	t.Parallel()

	ing, _ := startTestIngester(t, ingest.Config{FlushInterval: 10 * time.Millisecond})
	mux := http.NewServeMux()
	ing.Register(mux)
	NewReceiver(ing).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	jsonBody := []byte(`{"logs":[{"severity":"info","service":"checkout","body":"json-path"}]}`)
	resp := postOTLP(t, srv.URL+"/v1/logs", "application/json", "", jsonBody)
	if resp.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("json ingest status = %d body=%s", resp.StatusCode, body)
	}
	_ = resp.Body.Close()
}

func sampleLogsRequest(body string) *collogspb.ExportLogsServiceRequest {
	traceID, _ := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := model.ParseSpanID("00f067aa0ba902b7")
	return &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				kvString("service.name", "checkout"),
				kvString("env", "prod"),
			}},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano:   1_700_000_000_000_000_100,
					SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
					Body:           stringValue(body),
					TraceId:        traceID[:],
					SpanId:         spanID[:],
				}},
			}},
		}},
	}
}

func sampleTracesRequest(name string) *coltracepb.ExportTraceServiceRequest {
	traceID, _ := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := model.ParseSpanID("00f067aa0ba902b7")
	return &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				kvString("service.name", "checkout"),
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           traceID[:],
					SpanId:            spanID[:],
					Name:              name,
					Kind:              tracepb.Span_SPAN_KIND_SERVER,
					StartTimeUnixNano: 1_700_000_000_000_000_100,
					EndTimeUnixNano:   1_700_000_000_000_000_200,
					Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK},
				}},
			}},
		}},
	}
}

func startTestIngester(t *testing.T, cfg ingest.Config) (*ingest.Ingester, *memoryWriter) {
	t.Helper()
	writer := &memoryWriter{}
	if cfg.FlushInterval == 0 {
		cfg.FlushInterval = 10 * time.Millisecond
	}
	ing, err := ingest.New(cfg, writer)
	if err != nil {
		t.Fatalf("ingest.New: %v", err)
	}
	ing.Start()
	t.Cleanup(func() { _ = ing.Close(context.Background()) })
	return ing, writer
}

type memoryWriter struct {
	mu    sync.Mutex
	logs  []model.LogEntry
	spans []model.Span
}

func (w *memoryWriter) AppendLogs(_ context.Context, entries []model.LogEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.logs = append(w.logs, entries...)
	return nil
}

func (w *memoryWriter) AppendSpans(_ context.Context, spans []model.Span) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.spans = append(w.spans, spans...)
	return nil
}

func postOTLP(t *testing.T, url, contentType, encoding string, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func assertOTLPOK(t *testing.T, resp *http.Response) {
	t.Helper()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", resp.StatusCode, body)
	}
	if got := mediaType(resp.Header.Get("Content-Type")); got != contentTypeProtobuf {
		t.Fatalf("content-type = %q, want %q", got, contentTypeProtobuf)
	}
}

func assertOTLPJSONOK(t *testing.T, resp *http.Response) {
	t.Helper()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", resp.StatusCode, body)
	}
	if got := mediaType(resp.Header.Get("Content-Type")); got != contentTypeJSON {
		t.Fatalf("content-type = %q, want json", got)
	}
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("json response: %v (%s)", err, body)
	}
}

func mustMarshal(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	payload, err := proto.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return payload
}

func gzipBytes(t *testing.T, src []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(src); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func zstdBytes(t *testing.T, src []byte) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	defer func() { _ = enc.Close() }()
	return enc.EncodeAll(src, nil)
}
