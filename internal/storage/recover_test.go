package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/model"
)

func TestRecoverUnflushedWAL(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	cfg.FlushOnClose = Bool(false)

	eng, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	if err = eng.AppendLog(ctx, sampleLog("wal-log", 1_700_000_000_000_000_010, model.SeverityInfo)); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
	span := sampleSpan("wal-span", 1_700_000_000_000_000_020, testTraceID(3), testSpanID(3))
	if err = eng.AppendSpan(ctx, span); err != nil {
		t.Fatalf("AppendSpan: %v", err)
	}
	if err = eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })

	logs, err := reopened.QueryLogs(ctx, LogQuery{})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 1 || logs[0].Body != "wal-log" {
		t.Fatalf("replayed logs = %+v", bodies(logs))
	}
	spans, err := reopened.GetTrace(ctx, testTraceID(3))
	if err != nil {
		t.Fatalf("GetTrace: %v", err)
	}
	if len(spans) != 1 || spans[0].Name != "wal-span" {
		t.Fatalf("replayed spans = %+v", spans)
	}
	if reopened.Stats().BlockCount != 0 {
		t.Fatalf("unflushed recovery should not create blocks, stats=%+v", reopened.Stats())
	}
}

func TestRecoverCleansTempBlocks(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	tmp := filepath.Join(cfg.DataDir, "blocks", "partial.tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatalf("mkdir tmp: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "logs.blk"), []byte("torn"), 0o644); err != nil {
		t.Fatalf("write torn file: %v", err)
	}

	eng := openTestEngine(t, cfg)
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Fatalf("stale temp dir still present: %v", err)
	}
	if eng.Stats().BlockCount != 0 {
		t.Fatalf("temp dir should not be loaded as a block")
	}
}

func TestRecoverPartialFlushDoesNotDuplicate(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	cfg.FlushOnClose = Bool(false)

	eng, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	entry := sampleLog("already-flushed", 1_700_000_000_000_000_030, model.SeverityInfo)
	if err = eng.AppendLog(ctx, entry); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
	if err = eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err = eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate a crash after the block was published but before WAL truncation
	// by leaving the flushed records in the WAL. Recovery must skip LSNs that
	// are already present in committed blocks.
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })

	logs, err := reopened.QueryLogs(ctx, LogQuery{})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 1 {
		t.Fatalf("got %d logs after reopen, want 1 (no duplicates)", len(logs))
	}
}

func TestReopenIdempotent(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	ctx := context.Background()

	eng, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := eng.AppendLogs(ctx, []model.LogEntry{
		sampleLog("one", 1_700_000_000_000_000_040, model.SeverityInfo),
		sampleLog("two", 1_700_000_000_000_000_050, model.SeverityWarn),
	}); err != nil {
		t.Fatalf("AppendLogs: %v", err)
	}
	if err := eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	for i := 0; i < 2; i++ {
		reopened, err := Open(cfg)
		if err != nil {
			t.Fatalf("reopen %d: %v", i, err)
		}
		logs, err := reopened.QueryLogs(ctx, LogQuery{})
		if err != nil {
			_ = reopened.Close(ctx)
			t.Fatalf("QueryLogs reopen %d: %v", i, err)
		}
		if len(logs) != 2 {
			_ = reopened.Close(ctx)
			t.Fatalf("reopen %d got %d logs, want 2", i, len(logs))
		}
		if err := reopened.Close(ctx); err != nil {
			t.Fatalf("close reopen %d: %v", i, err)
		}
	}
}

func TestWALTruncationAfterFlush(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	cfg.WALSegmentSize = 512
	cfg.FlushOnClose = Bool(false)

	eng, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()

	for i := 0; i < 40; i++ {
		entry := sampleLog("truncate-payload-"+string(rune('a'+i%26)), 1_700_000_000_000_000_100+int64(i), model.SeverityInfo)
		if err = eng.AppendLog(ctx, entry); err != nil {
			t.Fatalf("AppendLog %d: %v", i, err)
		}
	}

	before, err := listWALSegments(walDir(cfg.DataDir))
	if err != nil {
		t.Fatalf("list wal before flush: %v", err)
	}
	if len(before) < 2 {
		t.Fatalf("expected WAL rotation, segments=%d", len(before))
	}

	if err = eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	after, err := listWALSegments(walDir(cfg.DataDir))
	if err != nil {
		t.Fatalf("list wal after flush: %v", err)
	}
	if len(after) >= len(before) {
		t.Fatalf("WAL segments before=%d after=%d, want truncation", len(before), len(after))
	}
	if eng.Stats().LastFlushedLSN == 0 {
		t.Fatal("expected last flushed LSN after flush")
	}
	if err = eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	logs, err := reopened.QueryLogs(ctx, LogQuery{})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 40 {
		t.Fatalf("reopened logs = %d, want 40", len(logs))
	}
}

func TestRecoverRebuildsMissingIndexes(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	eng, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	if err = eng.AppendLog(ctx, sampleLog("indexed", 1_700_000_000_000_000_060, model.SeverityError)); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
	if err = eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err = eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	metas, err := block.ListBlocks(cfg.DataDir)
	if err != nil || len(metas) != 1 {
		t.Fatalf("ListBlocks: %v metas=%d", err, len(metas))
	}
	dir := blockPath(cfg.DataDir, metas[0].ID)
	if err = os.Remove(filepath.Join(dir, logsIndexName)); err != nil {
		t.Fatalf("remove logs.idx: %v", err)
	}

	reopened, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	if _, err = os.Stat(filepath.Join(dir, logsIndexName)); err != nil {
		t.Fatalf("logs.idx was not rebuilt: %v", err)
	}
	sev := model.SeverityError
	logs, err := reopened.QueryLogs(ctx, LogQuery{MinSeverity: &sev, Service: "checkout"})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 1 {
		t.Fatalf("got %d logs, want 1", len(logs))
	}
}
