package storage

import (
	"context"
	"fmt"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func BenchmarkQueryBeforeAfterCompaction(b *testing.B) {
	cfg := Config{
		DataDir:               b.TempDir(),
		FlushThreshold:        64 << 20,
		FlushInterval:         -1,
		WALSyncMode:           WALSyncNone,
		ShardCount:            8,
		FlushOnClose:          Bool(false),
		CompactionMinBlocks:   2,
		CompactionMaxBlocks:   16,
		CompactionTargetBytes: 1 << 30,
	}
	eng, err := Open(cfg)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	b.Cleanup(func() { _ = eng.Close(context.Background()) })

	ctx := context.Background()
	const blocks = 8
	const perBlock = 150
	for i := 0; i < blocks; i++ {
		for j := 0; j < perBlock; j++ {
			n := i*perBlock + j
			entry := sampleLog(fmt.Sprintf("bench-%d", n), 1_700_000_000_000_000_000+int64(n), model.SeverityInfo)
			if err := eng.AppendLog(ctx, entry); err != nil {
				b.Fatalf("AppendLog: %v", err)
			}
		}
		if err := eng.Flush(ctx); err != nil {
			b.Fatalf("Flush: %v", err)
		}
	}

	b.Run("before", func(b *testing.B) {
		benchmarkQueryLogs(b, eng)
	})
	if err := eng.CompactOnce(ctx); err != nil {
		b.Fatalf("CompactOnce: %v", err)
	}
	b.Run("after", func(b *testing.B) {
		benchmarkQueryLogs(b, eng)
	})
}

func benchmarkQueryLogs(b *testing.B, eng *Engine) {
	b.Helper()
	ctx := context.Background()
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
