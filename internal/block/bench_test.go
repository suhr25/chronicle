package block

import (
	"path/filepath"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func BenchmarkWriteBlock(b *testing.B) {
	logs, spans := sampleRecords(1024, 1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dir := b.TempDir()
		if _, err := WriteBlock(dir, WriteInput{Logs: logs, Spans: spans}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReadLogs(b *testing.B) {
	dir := b.TempDir()
	logs, spans := sampleRecords(4096, 16)
	meta, err := WriteBlock(dir, WriteInput{Logs: logs, Spans: spans, ChunkSize: 512})
	if err != nil {
		b.Fatal(err)
	}
	r, err := OpenBlock(filepath.Join(dir, "blocks", meta.ID))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := r.ReadLogs(0, 0, func(*model.LogEntry) (bool, error) { return true, nil }); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGetTrace(b *testing.B) {
	dir := b.TempDir()
	spans := make([]*model.Span, 0, 1024)
	target := testTraceID(7)
	for i := 0; i < 1024; i++ {
		span := sampleSpan(int64(1000 + i))
		span.SpanID = testSpanID(byte(i%250 + 1))
		if i%32 == 0 {
			span.TraceID = target
		} else {
			span.TraceID = testTraceID(byte(i%200 + 8))
		}
		spans = append(spans, span)
	}
	meta, err := WriteBlock(dir, WriteInput{Spans: spans, ChunkSize: 128})
	if err != nil {
		b.Fatal(err)
	}
	r, err := OpenBlock(filepath.Join(dir, "blocks", meta.ID))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = r.Close() }()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.GetTrace(target); err != nil {
			b.Fatal(err)
		}
	}
}
