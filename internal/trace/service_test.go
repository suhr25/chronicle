package trace

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
)

func TestGetTraceBuildsWaterfallFromStorage(t *testing.T) {
	t.Parallel()

	eng := openTestEngine(t)
	svc := New(eng)
	ctx := context.Background()
	base := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC).UnixNano()

	spans := []model.Span{
		spanAt(7, 1, 0, "gateway", "POST /checkout", base, base+100, model.SpanStatusOk),
		spanAt(7, 2, 1, "checkout", "place-order", base+10, base+90, model.SpanStatusOk),
		spanAt(7, 3, 2, "payments", "charge", base+20, base+80, model.SpanStatusError),
	}
	if err := eng.AppendSpans(ctx, spans); err != nil {
		t.Fatalf("AppendSpans: %v", err)
	}
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := eng.AppendSpan(ctx, spanAt(7, 4, 2, "inventory", "reserve", base+30, base+50, model.SpanStatusOk)); err != nil {
		t.Fatalf("AppendSpan: %v", err)
	}

	wf, err := svc.GetTrace(ctx, testTraceID(7))
	if err != nil {
		t.Fatalf("GetTrace: %v", err)
	}
	if wf.SpanCount != 4 || wf.ErrorCount != 1 {
		t.Fatalf("waterfall counts = %+v", wf)
	}
	if wf.RootService != "gateway" || len(wf.Flatten()) != 4 {
		t.Fatalf("waterfall = %+v", wf)
	}

	_, err = svc.GetTrace(ctx, testTraceID(9))
	if !errors.Is(err, ErrTraceNotFound) {
		t.Fatalf("missing trace error = %v", err)
	}
}

func TestGetServiceGraphAndListServices(t *testing.T) {
	t.Parallel()

	eng := openTestEngine(t)
	svc := New(eng)
	ctx := context.Background()
	base := time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)

	inWindow := []model.Span{
		spanAt(1, 1, 0, "gateway", "root", base.UnixNano(), base.Add(100*time.Nanosecond).UnixNano(), model.SpanStatusOk),
		spanAt(1, 2, 1, "db", "query", base.Add(10*time.Nanosecond).UnixNano(), base.Add(40*time.Nanosecond).UnixNano(), model.SpanStatusError),
	}
	outside := spanAt(2, 1, 0, "worker", "job", base.Add(time.Hour).UnixNano(), base.Add(time.Hour+50).UnixNano(), model.SpanStatusOk)
	if err := eng.AppendSpans(ctx, append(inWindow, outside)); err != nil {
		t.Fatalf("AppendSpans: %v", err)
	}

	graph, err := svc.GetServiceGraph(ctx, base, base.Add(200*time.Nanosecond))
	if err != nil {
		t.Fatalf("GetServiceGraph: %v", err)
	}
	if len(graph.Nodes) != 2 {
		t.Fatalf("nodes = %+v", graph.Nodes)
	}
	if findNode(t, graph, "db").ErrorCount != 1 {
		t.Fatalf("db node = %+v", findNode(t, graph, "db"))
	}
	if findEdge(t, graph, "gateway", "db").CallCount != 1 {
		t.Fatalf("edges = %+v", graph.Edges)
	}

	services, err := svc.ListServices(ctx, base, base.Add(200*time.Nanosecond))
	if err != nil {
		t.Fatalf("ListServices: %v", err)
	}
	if len(services) != 2 || services[0].Service != "db" || services[1].Service != "gateway" {
		t.Fatalf("services = %+v", services)
	}

	_, err = svc.GetServiceGraph(ctx, base.Add(time.Second), base)
	if !errors.Is(err, ErrInvalidTimeRange) {
		t.Fatalf("inverted range error = %v", err)
	}
}

func TestServiceErrors(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	if _, err := (*Service)(nil).GetTrace(ctx, testTraceID(1)); !errors.Is(err, ErrNilService) {
		t.Fatalf("nil service error = %v", err)
	}
	if _, err := New(nil).ListServices(ctx, time.Time{}, time.Time{}); !errors.Is(err, ErrNilService) {
		t.Fatalf("nil store error = %v", err)
	}

	eng := openTestEngine(t)
	svc := New(eng)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := svc.GetTrace(canceled, testTraceID(1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled error = %v", err)
	}
	if _, err := svc.GetTrace(ctx, model.TraceID{}); err == nil {
		t.Fatal("expected zero trace id error")
	}
}

func openTestEngine(t *testing.T) *storage.Engine {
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
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	return eng
}
