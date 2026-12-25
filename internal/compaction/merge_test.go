package compaction

import (
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/index"
	"github.com/suhr25/chronicle/internal/model"
)

func TestCompactGroupMergesLogsSpansAndIndexes(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	trace := testTraceID(9)
	firstLogs := []*model.LogEntry{
		ptrLog(sampleLog("alpha timeout", 300, model.SeverityError)),
		ptrLog(sampleLog("bravo", 100, model.SeverityInfo)),
	}
	secondLogs := []*model.LogEntry{
		ptrLog(sampleLog("charlie timeout", 200, model.SeverityWarn)),
	}
	firstSpans := []*model.Span{
		ptrSpan(sampleSpan("GET /b", 250, trace, testSpanID(2))),
	}
	secondSpans := []*model.Span{
		ptrSpan(sampleSpan("GET /a", 150, trace, testSpanID(1))),
	}

	metaA := writeSourceBlock(t, dir, firstLogs, firstSpans, 1, 3)
	metaB := writeSourceBlock(t, dir, secondLogs, secondSpans, 4, 6)
	writeSourceIndexes(t, dir, metaA.ID)
	writeSourceIndexes(t, dir, metaB.ID)

	beforeLogs := queryLogsByService(t, dir, []block.Meta{*metaA, *metaB}, "checkout")
	beforeSpans := querySpansByTrace(t, dir, []block.Meta{*metaA, *metaB}, trace)

	result, err := CompactGroup(dir, []Info{
		infoFromMeta(*metaA),
		infoFromMeta(*metaB),
	})
	if err != nil {
		t.Fatalf("CompactGroup: %v", err)
	}
	if result.Meta.LogCount != 3 || result.Meta.SpanCount != 2 {
		t.Fatalf("merged counts logs=%d spans=%d", result.Meta.LogCount, result.Meta.SpanCount)
	}
	if result.Meta.MinLSN != 1 || result.Meta.MaxLSN != 6 {
		t.Fatalf("merged lsn %d-%d, want 1-6", result.Meta.MinLSN, result.Meta.MaxLSN)
	}
	if result.Meta.CompactionLevel != 1 {
		t.Fatalf("CompactionLevel = %d, want 1", result.Meta.CompactionLevel)
	}

	blockDir := filepath.Join(dir, "blocks", result.Meta.ID)
	for _, name := range []string{"meta.json", "logs.blk", "spans.blk", "traces.idx", "logs.idx", "spans.idx"} {
		if _, statErr := os.Stat(filepath.Join(blockDir, name)); statErr != nil {
			t.Fatalf("missing %s: %v", name, statErr)
		}
	}

	afterLogs := queryLogsByService(t, dir, []block.Meta{result.Meta}, "checkout")
	afterSpans := querySpansByTrace(t, dir, []block.Meta{result.Meta}, trace)
	if len(afterLogs) != len(beforeLogs) {
		t.Fatalf("log hits before=%d after=%d", len(beforeLogs), len(afterLogs))
	}
	sort.Strings(beforeLogs)
	sort.Strings(afterLogs)
	for i := range beforeLogs {
		if beforeLogs[i] != afterLogs[i] {
			t.Fatalf("log mismatch at %d: %q vs %q", i, beforeLogs[i], afterLogs[i])
		}
	}
	if len(afterSpans) != 2 || afterSpans[0] != "GET /a" || afterSpans[1] != "GET /b" {
		t.Fatalf("merged spans = %v", afterSpans)
	}
	if len(beforeSpans) != 2 {
		t.Fatalf("source spans = %v", beforeSpans)
	}

	reader, err := block.OpenBlock(blockDir)
	if err != nil {
		t.Fatalf("OpenBlock: %v", err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	got, err := reader.GetTrace(trace)
	if err != nil {
		t.Fatalf("GetTrace: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("GetTrace got %d, want 2", len(got))
	}

	var timestamps []int64
	if err := reader.ReadLogs(0, 0, func(entry *model.LogEntry) (bool, error) {
		timestamps = append(timestamps, entry.Timestamp)
		return true, nil
	}); err != nil {
		t.Fatalf("ReadLogs: %v", err)
	}
	for i := 1; i < len(timestamps); i++ {
		if timestamps[i] < timestamps[i-1] {
			t.Fatalf("merged logs not time ordered: %v", timestamps)
		}
	}
}

func TestCompactGroupRejectsSmallInput(t *testing.T) {
	t.Parallel()

	if _, err := CompactGroup(t.TempDir(), []Info{{ID: "only"}}); err == nil {
		t.Fatal("expected error for a single source")
	}
}

func writeSourceBlock(t *testing.T, dir string, logs []*model.LogEntry, spans []*model.Span, minLSN, maxLSN uint64) *block.Meta {
	t.Helper()
	meta, err := block.WriteBlock(dir, block.WriteInput{
		Logs:    logs,
		Spans:   spans,
		MinLSN:  minLSN,
		MaxLSN:  maxLSN,
		Sources: []string{"memtable"},
	})
	if err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	return meta
}

func writeSourceIndexes(t *testing.T, dir, id string) {
	t.Helper()
	blockDir := filepath.Join(dir, "blocks", id)
	reader, err := block.OpenBlock(blockDir)
	if err != nil {
		t.Fatalf("OpenBlock: %v", err)
	}
	persistedLogs, err := readAllLogs(reader)
	if err != nil {
		t.Fatalf("read logs: %v", err)
	}
	persistedSpans, err := readAllSpans(reader)
	if err != nil {
		t.Fatalf("read spans: %v", err)
	}
	_ = reader.Close()
	if err := writeMergedIndexes(blockDir, persistedLogs, persistedSpans); err != nil {
		t.Fatalf("write indexes: %v", err)
	}
}

func queryLogsByService(t *testing.T, dir string, metas []block.Meta, service string) []string {
	t.Helper()
	var bodies []string
	for _, meta := range metas {
		blockDir := filepath.Join(dir, "blocks", meta.ID)
		idx, err := index.OpenFile(filepath.Join(blockDir, logsIndexName))
		if err != nil {
			t.Fatalf("open logs index: %v", err)
		}
		want := map[uint32]struct{}{}
		for _, id := range idx.LookupLabel("service", service) {
			want[id] = struct{}{}
		}
		reader, err := block.OpenBlock(blockDir)
		if err != nil {
			t.Fatalf("OpenBlock: %v", err)
		}
		var docID uint32
		err = reader.ReadLogs(0, 0, func(entry *model.LogEntry) (bool, error) {
			id := docID
			docID++
			if _, ok := want[id]; ok {
				bodies = append(bodies, entry.Body)
			}
			return true, nil
		})
		_ = reader.Close()
		if err != nil {
			t.Fatalf("ReadLogs: %v", err)
		}
	}
	return bodies
}

func querySpansByTrace(t *testing.T, dir string, metas []block.Meta, trace model.TraceID) []string {
	t.Helper()
	var names []string
	for _, meta := range metas {
		reader, err := block.OpenBlock(filepath.Join(dir, "blocks", meta.ID))
		if err != nil {
			t.Fatalf("OpenBlock: %v", err)
		}
		spans, err := reader.GetTrace(trace)
		_ = reader.Close()
		if err != nil {
			t.Fatalf("GetTrace: %v", err)
		}
		for _, span := range spans {
			names = append(names, span.Name)
		}
	}
	return names
}

func infoFromMeta(meta block.Meta) Info {
	return Info{
		ID:              meta.ID,
		MinTime:         meta.MinTime,
		MaxTime:         meta.MaxTime,
		MinLSN:          meta.MinLSN,
		MaxLSN:          meta.MaxLSN,
		Bytes:           meta.CompressedBytes,
		LogCount:        meta.LogCount,
		SpanCount:       meta.SpanCount,
		CompactionLevel: meta.CompactionLevel,
	}
}

func sampleLog(body string, ts int64, sev model.Severity) model.LogEntry {
	return model.LogEntry{
		Timestamp:         ts,
		ObservedTimestamp: ts + 1,
		Severity:          sev,
		Service:           "checkout",
		Body:              body,
		TraceID:           testTraceID(1),
		SpanID:            testSpanID(1),
		Labels:            model.NewLabels("env", "prod"),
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
		EndTime:       start + 10,
		StatusCode:    model.SpanStatusOk,
		StatusMessage: "ok",
		Labels:        model.NewLabels("env", "prod"),
	}
}

func ptrLog(entry model.LogEntry) *model.LogEntry { return &entry }
func ptrSpan(span model.Span) *model.Span         { return &span }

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
