package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func TestConfigDefaultsAndValidation(t *testing.T) {
	t.Parallel()

	cfg, err := Config{}.withDefaults()
	if err != nil {
		t.Fatalf("withDefaults: %v", err)
	}
	if cfg.DataDir != defaultDataDir {
		t.Fatalf("DataDir = %q, want %q", cfg.DataDir, defaultDataDir)
	}
	if cfg.FlushThreshold != defaultFlushThreshold {
		t.Fatalf("FlushThreshold = %d, want %d", cfg.FlushThreshold, defaultFlushThreshold)
	}
	if cfg.FlushInterval != defaultFlushInterval {
		t.Fatalf("FlushInterval = %s, want %s", cfg.FlushInterval, defaultFlushInterval)
	}
	if cfg.WALSyncMode != WALSyncBatch {
		t.Fatalf("WALSyncMode = %q, want %q", cfg.WALSyncMode, WALSyncBatch)
	}
	if cfg.FlushOnClose == nil || !*cfg.FlushOnClose {
		t.Fatal("FlushOnClose should default to true")
	}

	if _, err := (Config{WALSyncMode: "sometimes"}).withDefaults(); err == nil {
		t.Fatal("expected invalid wal sync mode")
	}
	if _, err := (Config{FlushThreshold: -1}).withDefaults(); err == nil {
		t.Fatal("expected invalid flush threshold")
	}
}

func TestAppendQueryAndFlush(t *testing.T) {
	t.Parallel()

	eng := openTestEngine(t, testConfig(t))
	ctx := context.Background()

	logs := []model.LogEntry{
		sampleLog("alpha", 1_700_000_000_000_000_100, model.SeverityInfo),
		sampleLog("bravo timeout", 1_700_000_000_000_000_200, model.SeverityError),
		sampleLog("charlie", 1_700_000_000_000_000_300, model.SeverityWarn),
	}
	if err := eng.AppendLogs(ctx, logs); err != nil {
		t.Fatalf("AppendLogs: %v", err)
	}

	trace := testTraceID(7)
	spans := []model.Span{
		sampleSpan("GET /a", 1_700_000_000_000_000_150, trace, testSpanID(1)),
		sampleSpan("GET /b", 1_700_000_000_000_000_250, trace, testSpanID(2)),
	}
	if err := eng.AppendSpans(ctx, spans); err != nil {
		t.Fatalf("AppendSpans: %v", err)
	}

	gotLogs, err := eng.QueryLogs(ctx, LogQuery{})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(gotLogs) != 3 {
		t.Fatalf("QueryLogs got %d, want 3", len(gotLogs))
	}
	if gotLogs[0].Body != "alpha" || gotLogs[2].Body != "charlie" {
		t.Fatalf("logs not time ordered: %+v", bodies(gotLogs))
	}

	errSev := model.SeverityError
	filtered, err := eng.QueryLogs(ctx, LogQuery{
		MinSeverity:     &errSev,
		MessageContains: "timeout",
		Service:         "checkout",
		Labels:          model.NewLabels("env", "prod"),
		Limit:           1,
	})
	if err != nil {
		t.Fatalf("filtered QueryLogs: %v", err)
	}
	if len(filtered) != 1 || filtered[0].Body != "bravo timeout" {
		t.Fatalf("filtered logs = %+v", bodies(filtered))
	}

	gotSpans, err := eng.QuerySpans(ctx, SpanQuery{TraceID: trace, Operation: "GET /b"})
	if err != nil {
		t.Fatalf("QuerySpans: %v", err)
	}
	if len(gotSpans) != 1 || gotSpans[0].Name != "GET /b" {
		t.Fatalf("QuerySpans = %+v", gotSpans)
	}

	traceSpans, err := eng.GetTrace(ctx, trace)
	if err != nil {
		t.Fatalf("GetTrace: %v", err)
	}
	if len(traceSpans) != 2 {
		t.Fatalf("GetTrace got %d, want 2", len(traceSpans))
	}

	if err = eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	stats := eng.Stats()
	if stats.BlockCount != 1 {
		t.Fatalf("BlockCount = %d, want 1", stats.BlockCount)
	}
	if stats.LogCount != 3 || stats.SpanCount != 2 {
		t.Fatalf("counts logs=%d spans=%d", stats.LogCount, stats.SpanCount)
	}
	if stats.LastFlushedLSN == 0 {
		t.Fatal("LastFlushedLSN should be non-zero after flush")
	}
	if stats.ActiveMemtableBytes != 0 {
		t.Fatalf("active memtable bytes = %d, want 0", stats.ActiveMemtableBytes)
	}
	if stats.DiskBytes <= 0 {
		t.Fatalf("DiskBytes = %d, want > 0", stats.DiskBytes)
	}

	flushedLogs, err := eng.QueryLogs(ctx, LogQuery{MessageContains: "bravo"})
	if err != nil {
		t.Fatalf("QueryLogs after flush: %v", err)
	}
	if len(flushedLogs) != 1 || flushedLogs[0].Body != "bravo timeout" {
		t.Fatalf("flushed query = %+v", bodies(flushedLogs))
	}

	indexPath := filepath.Join(eng.cfg.DataDir, "blocks")
	entries, err := os.ReadDir(indexPath)
	if err != nil {
		t.Fatalf("read blocks: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("block dirs = %d, want 1", len(entries))
	}
	blockDir := filepath.Join(indexPath, entries[0].Name())
	for _, name := range []string{"meta.json", "logs.blk", "spans.blk", "traces.idx", "logs.idx", "spans.idx"} {
		if _, err := os.Stat(filepath.Join(blockDir, name)); err != nil {
			t.Fatalf("missing %s: %v", name, err)
		}
	}
}

func TestQueryLimitAndTimeRange(t *testing.T) {
	t.Parallel()

	eng := openTestEngine(t, testConfig(t))
	ctx := context.Background()
	base := int64(1_700_000_000_000_000_000)
	for i := 0; i < 5; i++ {
		if err := eng.AppendLog(ctx, sampleLog("msg", base+int64(i)*100, model.SeverityInfo)); err != nil {
			t.Fatalf("AppendLog: %v", err)
		}
	}
	got, err := eng.QueryLogs(ctx, LogQuery{Start: base + 100, End: base + 300, Limit: 2})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d logs, want 2", len(got))
	}
	if got[0].Timestamp != base+100 || got[1].Timestamp != base+200 {
		t.Fatalf("unexpected timestamps %d %d", got[0].Timestamp, got[1].Timestamp)
	}
}

func TestCloseRejectsFurtherOps(t *testing.T) {
	t.Parallel()

	eng := openTestEngine(t, testConfig(t))
	ctx := context.Background()
	if err := eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := eng.AppendLog(ctx, sampleLog("late", 1, model.SeverityInfo)); !errors.Is(err, ErrClosed) {
		t.Fatalf("AppendLog after close = %v, want ErrClosed", err)
	}
	if _, err := eng.QueryLogs(ctx, LogQuery{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("QueryLogs after close = %v, want ErrClosed", err)
	}
	if err := eng.Close(ctx); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestInvalidAppendAndQuery(t *testing.T) {
	t.Parallel()

	eng := openTestEngine(t, testConfig(t))
	ctx := context.Background()
	bad := sampleLog("bad", 1, model.SeverityInfo)
	bad.Service = ""
	if err := eng.AppendLog(ctx, bad); err == nil {
		t.Fatal("expected invalid log error")
	}
	if _, err := eng.QueryLogs(ctx, LogQuery{Limit: -1}); err == nil {
		t.Fatal("expected invalid query error")
	}
	if _, err := eng.GetTrace(ctx, model.TraceID{}); err == nil {
		t.Fatal("expected zero trace id error")
	}
}

func TestFlushOnClosePersistsMemtable(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	eng, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	if err = eng.AppendLog(ctx, sampleLog("persist", 1_700_000_000_000_000_001, model.SeverityInfo)); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
	if err = eng.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })

	got, err := reopened.QueryLogs(ctx, LogQuery{})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(got) != 1 || got[0].Body != "persist" {
		t.Fatalf("reopened logs = %+v", bodies(got))
	}
	if reopened.Stats().BlockCount != 1 {
		t.Fatalf("expected flushed block after close, stats=%+v", reopened.Stats())
	}
}

func testConfig(t *testing.T) Config {
	t.Helper()
	return Config{
		DataDir:         t.TempDir(),
		FlushThreshold:  64 << 20,
		FlushInterval:   -1,
		WALSyncMode:     WALSyncAlways,
		WALSegmentSize:  64 << 10,
		ShardCount:      4,
		FlushOnClose:    Bool(true),
		WALSyncInterval: 20 * time.Millisecond,
	}
}

func openTestEngine(t *testing.T, cfg Config) *Engine {
	t.Helper()
	eng, err := Open(cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	return eng
}

func sampleLog(body string, ts int64, sev model.Severity) model.LogEntry {
	return model.LogEntry{
		Timestamp:         ts,
		ObservedTimestamp: ts + 10,
		Severity:          sev,
		Service:           "checkout",
		Body:              body,
		TraceID:           testTraceID(1),
		SpanID:            testSpanID(1),
		Labels:            model.NewLabels("env", "prod"),
		Attributes:        map[string]string{"http.method": "POST"},
	}
}

func sampleSpan(name string, start int64, trace model.TraceID, spanID model.SpanID) model.Span {
	return model.Span{
		TraceID:       trace,
		SpanID:        spanID,
		Name:          name,
		Service:       "checkout",
		Kind:          model.SpanKindServer,
		StartTime:     start,
		EndTime:       start + 50,
		StatusCode:    model.SpanStatusOk,
		StatusMessage: "ok",
		Labels:        model.NewLabels("env", "prod"),
	}
}

func testTraceID(b byte) model.TraceID {
	var id model.TraceID
	id[15] = b
	return id
}

func testSpanID(b byte) model.SpanID {
	var id model.SpanID
	id[7] = b
	return id
}

func bodies(logs []model.LogEntry) []string {
	out := make([]string, len(logs))
	for i, entry := range logs {
		out[i] = entry.Body
	}
	return out
}
