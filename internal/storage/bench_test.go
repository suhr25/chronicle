package storage

import (
	"context"
	"fmt"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func BenchmarkAppendLogs(b *testing.B) {
	cfg := Config{
		DataDir:        b.TempDir(),
		FlushThreshold: 64 << 20,
		FlushInterval:  -1,
		WALSyncMode:    WALSyncNone,
		ShardCount:     8,
		FlushOnClose:   Bool(false),
	}
	eng, err := Open(cfg)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	b.Cleanup(func() { _ = eng.Close(context.Background()) })

	ctx := context.Background()
	entry := sampleLog("benchmark", 1_700_000_000_000_000_000, model.SeverityInfo)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		entry.Timestamp = 1_700_000_000_000_000_000 + int64(i)
		entry.Body = fmt.Sprintf("benchmark-%d", i)
		if err := eng.AppendLog(ctx, entry); err != nil {
			b.Fatalf("AppendLog: %v", err)
		}
	}
}

func BenchmarkQueryLogs(b *testing.B) {
	cfg := Config{
		DataDir:        b.TempDir(),
		FlushThreshold: 64 << 20,
		FlushInterval:  -1,
		WALSyncMode:    WALSyncNone,
		ShardCount:     8,
		FlushOnClose:   Bool(false),
	}
	eng, err := Open(cfg)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	b.Cleanup(func() { _ = eng.Close(context.Background()) })

	ctx := context.Background()
	for i := 0; i < 1000; i++ {
		entry := sampleLog(fmt.Sprintf("query-%d", i), 1_700_000_000_000_000_000+int64(i), model.SeverityInfo)
		if err := eng.AppendLog(ctx, entry); err != nil {
			b.Fatalf("AppendLog: %v", err)
		}
	}
	if err := eng.Flush(ctx); err != nil {
		b.Fatalf("Flush: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := eng.QueryLogs(ctx, LogQuery{Service: "checkout", Limit: 50})
		if err != nil {
			b.Fatalf("QueryLogs: %v", err)
		}
		if len(got) == 0 {
			b.Fatal("expected query hits")
		}
	}
}
