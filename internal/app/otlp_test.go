package app

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
)

func TestOTLPComponentHTTPAndGRPCRoundTrip(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Ingest.FlushInterval = 10 * time.Millisecond

	store := NewStorage(cfg.Storage)
	httpServer := NewHTTPServer(cfg.Server, testLogger())
	ing := NewIngest(cfg.Ingest, store, httpServer, testLogger())
	recv := NewOTLP(cfg.OTLP, ing, httpServer, testLogger())

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	if err := store.Start(ctx); err != nil {
		t.Fatalf("storage Start: %v", err)
	}
	if err := ing.Start(ctx); err != nil {
		t.Fatalf("ingest Start: %v", err)
	}
	if err := recv.Start(ctx); err != nil {
		t.Fatalf("otlp Start: %v", err)
	}
	if err := httpServer.Start(ctx); err != nil {
		t.Fatalf("http Start: %v", err)
	}
	t.Cleanup(func() {
		_ = httpServer.Stop(context.Background())
		_ = recv.Stop(context.Background())
		_ = ing.Stop(context.Background())
		_ = store.Stop(context.Background())
	})

	payload, err := proto.Marshal(appLogsRequest("via-otlp-http"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+httpServer.Addr()+"/v1/otlp/logs", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/otlp/logs: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d body=%s", resp.StatusCode, body)
	}

	conn, err := grpc.NewClient(recv.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	if _, exportErr := collogspb.NewLogsServiceClient(conn).Export(ctx, appLogsRequest("via-otlp-grpc")); exportErr != nil {
		t.Fatalf("grpc logs Export: %v", exportErr)
	}
	if _, exportErr := coltracepb.NewTraceServiceClient(conn).Export(ctx, appTracesRequest("via-otlp-span")); exportErr != nil {
		t.Fatalf("grpc traces Export: %v", exportErr)
	}

	if err = httpServer.Stop(ctx); err != nil {
		t.Fatalf("http Stop: %v", err)
	}
	if err = recv.Stop(ctx); err != nil {
		t.Fatalf("otlp Stop: %v", err)
	}
	if err = ing.Stop(ctx); err != nil {
		t.Fatalf("ingest Stop: %v", err)
	}

	logs, err := store.Engine().QueryLogs(ctx, storage.LogQuery{MessageContains: "via-otlp"})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 2 {
		t.Fatalf("logs = %+v", logs)
	}

	traceID, err := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("ParseTraceID: %v", err)
	}
	spans, err := store.Engine().GetTrace(ctx, traceID)
	if err != nil {
		t.Fatalf("GetTrace: %v", err)
	}
	if len(spans) != 1 || spans[0].Name != "via-otlp-span" {
		t.Fatalf("GetTrace = %+v", spans)
	}
}

func TestOTLPDisabledGRPCStillMountsHTTP(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Ingest.FlushInterval = 10 * time.Millisecond
	cfg.OTLP.GRPCEnabled = false

	store := NewStorage(cfg.Storage)
	httpServer := NewHTTPServer(cfg.Server, testLogger())
	ing := NewIngest(cfg.Ingest, store, httpServer, testLogger())
	recv := NewOTLP(cfg.OTLP, ing, httpServer, testLogger())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := store.Start(ctx); err != nil {
		t.Fatalf("storage Start: %v", err)
	}
	if err := ing.Start(ctx); err != nil {
		t.Fatalf("ingest Start: %v", err)
	}
	if err := recv.Start(ctx); err != nil {
		t.Fatalf("otlp Start: %v", err)
	}
	if recv.GRPCAddr() != "" {
		t.Fatalf("disabled grpc addr = %q", recv.GRPCAddr())
	}
	if err := httpServer.Start(ctx); err != nil {
		t.Fatalf("http Start: %v", err)
	}
	t.Cleanup(func() {
		_ = httpServer.Stop(context.Background())
		_ = recv.Stop(context.Background())
		_ = ing.Stop(context.Background())
		_ = store.Stop(context.Background())
	})

	payload, err := proto.Marshal(appLogsRequest("http-only"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+httpServer.Addr()+"/v1/otlp/logs", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestOTLPStopWithoutStart(t *testing.T) {
	t.Parallel()

	recv := NewOTLP(testConfig().OTLP, nil, nil, nil)
	if err := recv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func appLogsRequest(body string) *collogspb.ExportLogsServiceRequest {
	return &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{
				Key:   "service.name",
				Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "checkout"}},
			}}},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano:   uint64(time.Now().UnixNano()),
					SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
					Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: body}},
				}},
			}},
		}},
	}
}

func appTracesRequest(name string) *coltracepb.ExportTraceServiceRequest {
	traceID, _ := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := model.ParseSpanID("00f067aa0ba902b7")
	now := uint64(time.Now().UnixNano())
	return &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{
				Key:   "service.name",
				Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "checkout"}},
			}}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           traceID[:],
					SpanId:            spanID[:],
					Name:              name,
					Kind:              tracepb.Span_SPAN_KIND_SERVER,
					StartTimeUnixNano: now,
					EndTimeUnixNano:   now + 100,
				}},
			}},
		}},
	}
}
