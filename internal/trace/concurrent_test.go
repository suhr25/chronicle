package trace

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func TestConcurrentWaterfallAndGraph(t *testing.T) {
	t.Parallel()

	spans := nestedFixture()
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			wf := BuildWaterfall(spans)
			if wf.SpanCount != len(spans) || len(wf.Flatten()) != len(spans) {
				errCh <- errString("unexpected waterfall size")
			}
			graph := BuildServiceGraph(spans)
			if len(graph.Nodes) == 0 || len(graph.Edges) == 0 {
				errCh <- errString("unexpected empty graph")
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestServiceConcurrentReads(t *testing.T) {
	t.Parallel()

	eng := openTestEngine(t)
	svc := New(eng)
	ctx := context.Background()
	base := time.Date(2024, 7, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	spans := []model.Span{
		spanAt(3, 1, 0, "gateway", "root", base, base+100, model.SpanStatusOk),
		spanAt(3, 2, 1, "db", "query", base+10, base+40, model.SpanStatusOk),
	}
	if err := eng.AppendSpans(ctx, spans); err != nil {
		t.Fatalf("AppendSpans: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			wf, err := svc.GetTrace(ctx, testTraceID(3))
			if err != nil {
				errCh <- err
				return
			}
			if wf.SpanCount != 2 {
				errCh <- errString("unexpected trace size")
			}
			graph, err := svc.GetServiceGraph(ctx, time.Time{}, time.Time{})
			if err != nil {
				errCh <- err
				return
			}
			// A concurrent writer may add "worker" while readers snapshot the graph.
			if n := len(graph.Nodes); n != 2 && n != 3 {
				errCh <- errString("unexpected service count")
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = eng.AppendSpan(ctx, spanAt(4, 1, 0, "worker", "job", base+200, base+250, model.SpanStatusOk))
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
}

type errString string

func (e errString) Error() string { return string(e) }

func nestedFixture() []model.Span {
	return []model.Span{
		spanAt(1, 1, 0, "gateway", "POST /checkout", 0, 100, model.SpanStatusOk),
		spanAt(1, 2, 1, "checkout", "place-order", 10, 90, model.SpanStatusOk),
		spanAt(1, 3, 2, "payments", "charge", 20, 70, model.SpanStatusOk),
		spanAt(1, 4, 2, "inventory", "reserve", 30, 60, model.SpanStatusError),
		spanAt(1, 5, 1, "auth", "verify", 0, 15, model.SpanStatusOk),
	}
}
