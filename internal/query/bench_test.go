package query

import (
	"context"
	"fmt"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
)

func BenchmarkExecuteFilterAndCount(b *testing.B) {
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
	for i := 0; i < 500; i++ {
		entry := model.LogEntry{
			Timestamp:         int64(1_700_000_000_000_000_000 + i),
			ObservedTimestamp: int64(1_700_000_000_000_000_000 + i),
			Severity:          model.SeverityInfo,
			Service:           "api",
			Body:              fmt.Sprintf("request timeout %d", i),
			Labels:            model.NewLabels("env", "prod", "path", "/v1/checkout"),
		}
		if i%2 == 0 {
			entry.Service = "web"
			entry.Body = "healthcheck"
		}
		if err := eng.AppendLog(ctx, entry); err != nil {
			b.Fatal(err)
		}
		if i == 249 {
			if err := eng.Flush(ctx); err != nil {
				b.Fatal(err)
			}
		}
	}

	qe := New(eng, Options{DefaultLimit: 1000})
	req := Request{Query: `logs service="api" ~"timeout" | count by (service)`, Limit: 100}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := qe.Execute(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}
