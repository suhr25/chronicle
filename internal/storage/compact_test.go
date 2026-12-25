package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/model"
)

func TestCompactOncePreservesQueriesAndMaxLSN(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	cfg.FlushOnClose = Bool(false)
	cfg.CompactionMinBlocks = 2
	cfg.CompactionMaxBlocks = 8
	cfg.CompactionTargetBytes = 1 << 30

	eng, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()

	trace := testTraceID(4)
	if err = eng.AppendLogs(ctx, []model.LogEntry{
		sampleLog("alpha timeout", 1_700_000_000_000_000_100, model.SeverityError),
		sampleLog("bravo", 1_700_000_000_000_000_200, model.SeverityInfo),
	}); err != nil {
		t.Fatalf("AppendLogs: %v", err)
	}
	if err = eng.AppendSpan(ctx, sampleSpan("GET /a", 1_700_000_000_000_000_150, trace, testSpanID(1))); err != nil {
		t.Fatalf("AppendSpan: %v", err)
	}
	if err = eng.Flush(ctx); err != nil {
		t.Fatalf("Flush 1: %v", err)
	}

	if err = eng.AppendLogs(ctx, []model.LogEntry{
		sampleLog("charlie timeout", 1_700_000_000_000_000_300, model.SeverityWarn),
	}); err != nil {
		t.Fatalf("AppendLogs 2: %v", err)
	}
	if err = eng.AppendSpan(ctx, sampleSpan("GET /b", 1_700_000_000_000_000_250, trace, testSpanID(2))); err != nil {
		t.Fatalf("AppendSpan 2: %v", err)
	}
	if err = eng.Flush(ctx); err != nil {
		t.Fatalf("Flush 2: %v", err)
	}
	if eng.Stats().BlockCount != 2 {
		t.Fatalf("BlockCount = %d, want 2", eng.Stats().BlockCount)
	}

	beforeLogs, err := eng.QueryLogs(ctx, LogQuery{Service: "checkout", MessageContains: "timeout"})
	if err != nil {
		t.Fatalf("QueryLogs before: %v", err)
	}
	beforeSpans, err := eng.GetTrace(ctx, trace)
	if err != nil {
		t.Fatalf("GetTrace before: %v", err)
	}
	maxLSN := eng.Stats().LastFlushedLSN

	if err = eng.CompactOnce(ctx); err != nil {
		t.Fatalf("CompactOnce: %v", err)
	}
	if eng.Stats().BlockCount != 1 {
		t.Fatalf("BlockCount after compact = %d, want 1", eng.Stats().BlockCount)
	}
	stats := eng.CompactionStats()
	if stats.Runs != 1 || stats.BlocksCompacted != 2 || stats.BlocksProduced != 1 {
		t.Fatalf("compaction stats = %+v", stats)
	}

	afterLogs, err := eng.QueryLogs(ctx, LogQuery{Service: "checkout", MessageContains: "timeout"})
	if err != nil {
		t.Fatalf("QueryLogs after: %v", err)
	}
	if len(afterLogs) != len(beforeLogs) {
		t.Fatalf("timeout logs before=%d after=%d", len(beforeLogs), len(afterLogs))
	}
	for i := range beforeLogs {
		if beforeLogs[i].Body != afterLogs[i].Body {
			t.Fatalf("log mismatch %q vs %q", beforeLogs[i].Body, afterLogs[i].Body)
		}
	}
	afterSpans, err := eng.GetTrace(ctx, trace)
	if err != nil {
		t.Fatalf("GetTrace after: %v", err)
	}
	if len(afterSpans) != len(beforeSpans) || len(afterSpans) != 2 {
		t.Fatalf("trace spans before=%d after=%d", len(beforeSpans), len(afterSpans))
	}

	if err = eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })

	if reopened.Stats().LastFlushedLSN != maxLSN {
		t.Fatalf("LastFlushedLSN = %d, want %d", reopened.Stats().LastFlushedLSN, maxLSN)
	}
	logs, err := reopened.QueryLogs(ctx, LogQuery{})
	if err != nil {
		t.Fatalf("QueryLogs reopen: %v", err)
	}
	if len(logs) != 3 {
		t.Fatalf("reopened logs = %d, want 3 (no WAL replay duplicates)", len(logs))
	}
	spans, err := reopened.GetTrace(ctx, trace)
	if err != nil {
		t.Fatalf("GetTrace reopen: %v", err)
	}
	if len(spans) != 2 {
		t.Fatalf("reopened spans = %d, want 2", len(spans))
	}

	metas, err := block.ListBlocks(cfg.DataDir)
	if err != nil {
		t.Fatalf("ListBlocks: %v", err)
	}
	if len(metas) != 1 {
		t.Fatalf("disk blocks = %d, want 1", len(metas))
	}
	if metas[0].MaxLSN != maxLSN {
		t.Fatalf("compacted MaxLSN = %d, want %d", metas[0].MaxLSN, maxLSN)
	}
	dir := blockPath(cfg.DataDir, metas[0].ID)
	for _, name := range []string{"logs.idx", "spans.idx", "traces.idx"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("missing %s: %v", name, err)
		}
	}
}

func TestEnforceRetentionExpiresOldBlocks(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	cfg.FlushOnClose = Bool(false)
	cfg.RetentionTTL = time.Hour

	eng, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()

	oldTS := time.Now().Add(-2 * time.Hour).UnixNano()
	freshTS := time.Now().UnixNano()
	if err = eng.AppendLog(ctx, sampleLog("expired", oldTS, model.SeverityInfo)); err != nil {
		t.Fatalf("AppendLog old: %v", err)
	}
	if err = eng.Flush(ctx); err != nil {
		t.Fatalf("Flush old: %v", err)
	}
	if err = eng.AppendLog(ctx, sampleLog("kept", freshTS, model.SeverityInfo)); err != nil {
		t.Fatalf("AppendLog fresh: %v", err)
	}
	if err = eng.Flush(ctx); err != nil {
		t.Fatalf("Flush fresh: %v", err)
	}
	maxLSN := eng.Stats().LastFlushedLSN

	if err = eng.EnforceRetention(ctx); err != nil {
		t.Fatalf("EnforceRetention: %v", err)
	}
	if eng.Stats().BlockCount != 1 {
		t.Fatalf("BlockCount = %d, want 1", eng.Stats().BlockCount)
	}
	if eng.CompactionStats().BlocksExpired != 1 {
		t.Fatalf("BlocksExpired = %d, want 1", eng.CompactionStats().BlocksExpired)
	}
	logs, err := eng.QueryLogs(ctx, LogQuery{})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 1 || logs[0].Body != "kept" {
		t.Fatalf("remaining logs = %+v", bodies(logs))
	}

	if err = eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	if reopened.Stats().LastFlushedLSN < maxLSN {
		t.Fatalf("LastFlushedLSN = %d, want >= %d", reopened.Stats().LastFlushedLSN, maxLSN)
	}
	got, err := reopened.QueryLogs(ctx, LogQuery{})
	if err != nil {
		t.Fatalf("QueryLogs reopen: %v", err)
	}
	if len(got) != 1 || got[0].Body != "kept" {
		t.Fatalf("reopened logs = %+v, expired WAL data must not replay", bodies(got))
	}
}

func TestRetentionPreservesMaxLSNWhenAllBlocksExpire(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	cfg.FlushOnClose = Bool(false)
	cfg.RetentionTTL = time.Hour

	eng, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	oldTS := time.Now().Add(-3 * time.Hour).UnixNano()
	if err = eng.AppendLog(ctx, sampleLog("gone", oldTS, model.SeverityInfo)); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
	if err = eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	maxLSN := eng.Stats().LastFlushedLSN
	if err = eng.EnforceRetention(ctx); err != nil {
		t.Fatalf("EnforceRetention: %v", err)
	}
	if eng.Stats().BlockCount != 0 {
		t.Fatalf("BlockCount = %d, want 0", eng.Stats().BlockCount)
	}
	if err = eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	if reopened.Stats().LastFlushedLSN != maxLSN {
		t.Fatalf("LastFlushedLSN = %d, want %d", reopened.Stats().LastFlushedLSN, maxLSN)
	}
	logs, err := reopened.QueryLogs(ctx, LogQuery{})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 0 {
		t.Fatalf("expired logs replayed: %+v", bodies(logs))
	}
}
