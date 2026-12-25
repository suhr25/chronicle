package otlp

import (
	"context"
	"sync"
	"testing"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/status"

	"github.com/suhr25/chronicle/internal/ingest"
	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
)

func TestGRPCRoundTripLogsAndTraces(t *testing.T) {
	t.Parallel()

	eng := openStorage(t)
	ing, err := ingest.New(ingest.Config{FlushInterval: 10 * time.Millisecond}, eng)
	if err != nil {
		t.Fatalf("ingest.New: %v", err)
	}
	ing.Start()
	t.Cleanup(func() { _ = ing.Close(context.Background()) })

	srv := NewGRPCServer(GRPCConfig{Addr: "127.0.0.1:0"}, ing, nil)
	if startErr := srv.Start(); startErr != nil {
		t.Fatalf("Start: %v", startErr)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })

	conn := dialGRPC(t, srv.Addr())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, exportErr := collogspb.NewLogsServiceClient(conn).Export(ctx, sampleLogsRequest("grpc-log"), grpc.UseCompressor(gzip.Name)); exportErr != nil {
		t.Fatalf("logs Export: %v", exportErr)
	}
	if _, exportErr := coltracepb.NewTraceServiceClient(conn).Export(ctx, sampleTracesRequest("grpc-span")); exportErr != nil {
		t.Fatalf("traces Export: %v", exportErr)
	}

	logs, err := eng.QueryLogs(ctx, storage.LogQuery{Service: "checkout", MessageContains: "grpc-log"})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 1 || logs[0].Body != "grpc-log" {
		t.Fatalf("QueryLogs = %+v", logs)
	}

	spans, err := eng.QuerySpans(ctx, storage.SpanQuery{Service: "checkout", Operation: "grpc-span"})
	if err != nil {
		t.Fatalf("QuerySpans: %v", err)
	}
	if len(spans) != 1 || spans[0].Name != "grpc-span" {
		t.Fatalf("QuerySpans = %+v", spans)
	}

	traceID, err := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("ParseTraceID: %v", err)
	}
	trace, err := eng.GetTrace(ctx, traceID)
	if err != nil {
		t.Fatalf("GetTrace: %v", err)
	}
	if len(trace) != 1 || trace[0].Name != "grpc-span" {
		t.Fatalf("GetTrace = %+v", trace)
	}
}

func TestGRPCResourceExhaustedAndInvalidArgument(t *testing.T) {
	t.Parallel()

	ing, _ := startTestIngester(t, ingest.Config{
		RateLimitPerSec: 1,
		RateLimitBurst:  1,
		FlushInterval:   10 * time.Millisecond,
	})
	srv := NewGRPCServer(GRPCConfig{Addr: "127.0.0.1:0"}, ing, nil)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })

	conn := dialGRPC(t, srv.Addr())
	client := collogspb.NewLogsServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.Export(ctx, sampleLogsRequest("first")); err != nil {
		t.Fatalf("first Export: %v", err)
	}
	_, err := client.Export(ctx, sampleLogsRequest("second"))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("rate limit code = %v, err=%v", status.Code(err), err)
	}

	invalid := sampleTracesRequest("bad")
	invalid.ResourceSpans[0].ScopeSpans[0].Spans[0].TraceId = nil
	invalid.ResourceSpans[0].ScopeSpans[0].Spans[0].SpanId = nil
	_, err = coltracepb.NewTraceServiceClient(conn).Export(ctx, invalid)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid code = %v, err=%v", status.Code(err), err)
	}
}

func TestGRPCBackpressureResourceExhausted(t *testing.T) {
	t.Parallel()

	block := newBlockingWriter()
	ing, err := ingest.New(ingest.Config{
		QueueCapacity: 1,
		MaxBatchSize:  1,
		FlushInterval: time.Hour,
		Workers:       1,
	}, block)
	if err != nil {
		t.Fatalf("ingest.New: %v", err)
	}
	ing.Start()
	t.Cleanup(func() {
		block.release()
		_ = ing.Close(context.Background())
	})

	srv := NewGRPCServer(GRPCConfig{Addr: "127.0.0.1:0"}, ing, nil)
	if startErr := srv.Start(); startErr != nil {
		t.Fatalf("Start: %v", startErr)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })

	conn := dialGRPC(t, srv.Addr())
	client := collogspb.NewLogsServiceClient(conn)

	started := make(chan struct{})
	go func() {
		close(started)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = client.Export(ctx, sampleLogsRequest("held"))
	}()
	<-started
	block.waitUntilEntered(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = client.Export(ctx, sampleLogsRequest("rejected"))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("backpressure code = %v, err=%v", status.Code(err), err)
	}
	block.release()
}

func TestGRPCUnavailableAfterIngestClose(t *testing.T) {
	t.Parallel()

	ing, _ := startTestIngester(t, ingest.Config{FlushInterval: 10 * time.Millisecond})
	srv := NewGRPCServer(GRPCConfig{Addr: "127.0.0.1:0"}, ing, nil)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })

	if err := ing.Close(context.Background()); err != nil {
		t.Fatalf("Close ingest: %v", err)
	}

	conn := dialGRPC(t, srv.Addr())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := collogspb.NewLogsServiceClient(conn).Export(ctx, sampleLogsRequest("closed"))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("closed code = %v, err=%v", status.Code(err), err)
	}
}

func TestGRPCConcurrentExportsRace(t *testing.T) {
	t.Parallel()

	eng := openStorage(t)
	ing, err := ingest.New(ingest.Config{FlushInterval: 10 * time.Millisecond}, eng)
	if err != nil {
		t.Fatalf("ingest.New: %v", err)
	}
	ing.Start()
	t.Cleanup(func() { _ = ing.Close(context.Background()) })

	srv := NewGRPCServer(GRPCConfig{Addr: "127.0.0.1:0"}, ing, nil)
	if startErr := srv.Start(); startErr != nil {
		t.Fatalf("Start: %v", startErr)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })

	conn := dialGRPC(t, srv.Addr())
	client := collogspb.NewLogsServiceClient(conn)

	const workers = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, exportErr := client.Export(ctx, sampleLogsRequest("race"))
			errCh <- exportErr
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent Export: %v", err)
		}
	}

	logs, err := eng.QueryLogs(context.Background(), storage.LogQuery{MessageContains: "race"})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != workers {
		t.Fatalf("logs = %d, want %d", len(logs), workers)
	}
}

func TestGRPCStopWithoutStart(t *testing.T) {
	t.Parallel()

	srv := NewGRPCServer(GRPCConfig{Addr: "127.0.0.1:0"}, nil, nil)
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

type blockingWriter struct {
	entered   chan struct{}
	releaseCh chan struct{}
}

func newBlockingWriter() *blockingWriter {
	return &blockingWriter{
		entered:   make(chan struct{}),
		releaseCh: make(chan struct{}),
	}
}

func (b *blockingWriter) AppendLogs(context.Context, []model.LogEntry) error {
	select {
	case <-b.entered:
	default:
		close(b.entered)
	}
	<-b.releaseCh
	return nil
}

func (b *blockingWriter) AppendSpans(context.Context, []model.Span) error { return nil }

func (b *blockingWriter) waitUntilEntered(t *testing.T) {
	t.Helper()
	select {
	case <-b.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not receive a batch")
	}
}

func (b *blockingWriter) release() {
	select {
	case <-b.releaseCh:
	default:
		close(b.releaseCh)
	}
}

func dialGRPC(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func openStorage(t *testing.T) *storage.Engine {
	t.Helper()
	eng, err := storage.Open(storage.Config{
		DataDir:        t.TempDir(),
		FlushThreshold: 64 << 20,
		FlushInterval:  -1,
		WALSyncMode:    storage.WALSyncAlways,
		WALSegmentSize: 64 << 10,
		ShardCount:     4,
		FlushOnClose:   storage.Bool(true),
	})
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	return eng
}
