package trace

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
)

func BenchmarkBuildWaterfall(b *testing.B) {
	spans := benchSpans(200)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wf := BuildWaterfall(spans)
		if wf.SpanCount != len(spans) {
			b.Fatalf("span count = %d", wf.SpanCount)
		}
	}
}

func BenchmarkBuildServiceGraph(b *testing.B) {
	spans := benchSpans(500)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		graph := BuildServiceGraph(spans)
		if len(graph.Nodes) == 0 {
			b.Fatal("empty graph")
		}
	}
}

func BenchmarkGetTrace(b *testing.B) {
	eng, err := storage.Open(storage.Config{
		DataDir:        b.TempDir(),
		FlushThreshold: 64 << 20,
		FlushInterval:  -1,
		WALSyncMode:    storage.WALSyncNone,
		ShardCount:     4,
		FlushOnClose:   storage.Bool(true),
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = eng.Close(context.Background()) })

	ctx := context.Background()
	spans := benchSpans(80)
	if err := eng.AppendSpans(ctx, spans); err != nil {
		b.Fatal(err)
	}
	svc := New(eng)
	id := spans[0].TraceID
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := svc.GetTrace(ctx, id); err != nil {
			b.Fatal(err)
		}
	}
}

func benchSpans(n int) []model.Span {
	if n < 1 {
		n = 1
	}
	spans := make([]model.Span, 0, n)
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	spans = append(spans, spanAt(1, 1, 0, "gateway", "root", base, base+int64(n)*10, model.SpanStatusOk))
	services := []string{"checkout", "payments", "inventory", "auth", "db"}
	for i := 2; i <= n; i++ {
		parent := 1
		if i > 2 && i%3 == 0 {
			parent = i / 2
			if parent == 0 {
				parent = 1
			}
		}
		start := base + int64(i)
		spans = append(spans, spanAt(1, i, parent, services[i%len(services)], fmt.Sprintf("op-%d", i), start, start+20, model.SpanStatusOk))
	}
	return spans
}
