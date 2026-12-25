package memtable

import (
	"fmt"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func BenchmarkInsertLog(b *testing.B) {
	tbl, err := New(Options{ShardCount: 16, MaxBytes: 1 << 40})
	if err != nil {
		b.Fatal(err)
	}
	entry := sampleLog("benchmark", 1_700_000_000_000_000_000, model.NewLabels("env", "prod"))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := tbl.InsertLog(&entry, uint64(i+1)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInsertSpan(b *testing.B) {
	tbl, err := New(Options{ShardCount: 16, MaxBytes: 1 << 40})
	if err != nil {
		b.Fatal(err)
	}
	trace, _ := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := model.ParseSpanID("00f067aa0ba902b7")
	span := sampleSpan("benchmark", 1_700_000_000_000_000_000, trace, spanID)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := tbl.InsertSpan(&span, uint64(i+1)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInsertLogParallel(b *testing.B) {
	tbl, err := New(Options{ShardCount: 16, MaxBytes: 1 << 40})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		entry := sampleLog("parallel", 1_700_000_000_000_000_000, model.NewLabels("env", "prod"))
		var lsn uint64
		for pb.Next() {
			lsn++
			entry.Labels = model.NewLabels("env", "prod", "worker", fmt.Sprintf("%d", lsn%16))
			if err := tbl.InsertLog(&entry, lsn); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkGetTrace(b *testing.B) {
	tbl, err := New(Options{ShardCount: 16, MaxBytes: 1 << 40})
	if err != nil {
		b.Fatal(err)
	}
	trace, _ := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	for i := 0; i < 32; i++ {
		var spanID model.SpanID
		spanID[7] = byte(i + 1)
		span := sampleSpan("bench", 1_700_000_000_000_000_000+int64(i), trace, spanID)
		if err := tbl.InsertSpan(&span, uint64(i+1)); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got := tbl.GetTrace(trace)
		if len(got) != 32 {
			b.Fatalf("GetTrace = %d", len(got))
		}
	}
}

func BenchmarkGetTraceParallel(b *testing.B) {
	tbl, err := New(Options{ShardCount: 16, MaxBytes: 1 << 40})
	if err != nil {
		b.Fatal(err)
	}
	traces := make([]model.TraceID, 16)
	for i := 0; i < 16; i++ {
		traces[i][0] = byte(i + 1)
		traces[i][15] = 9
		for j := 0; j < 8; j++ {
			var spanID model.SpanID
			spanID[0] = byte(i + 1)
			spanID[7] = byte(j + 1)
			span := sampleSpan("bench", 1_700_000_000_000_000_000+int64(j), traces[i], spanID)
			if err := tbl.InsertSpan(&span, uint64(i*8+j+1)); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			got := tbl.GetTrace(traces[i%len(traces)])
			if len(got) != 8 {
				b.Fatalf("GetTrace = %d", len(got))
			}
			i++
		}
	})
}
