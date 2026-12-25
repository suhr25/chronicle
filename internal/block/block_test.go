package block

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func TestWriteReopenFullAndRangeReads(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	logs, spans := sampleRecords(12, 12)
	meta, err := WriteBlock(dir, WriteInput{
		Logs:            logs,
		Spans:           spans,
		MinLSN:          10,
		MaxLSN:          40,
		CompactionLevel: 1,
		Sources:         []string{"memtable"},
		ChunkSize:       4,
	})
	if err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if meta.LogCount != 12 || meta.SpanCount != 12 {
		t.Fatalf("counts logs=%d spans=%d", meta.LogCount, meta.SpanCount)
	}
	if meta.MinLSN != 10 || meta.MaxLSN != 40 {
		t.Fatalf("lsn range %d-%d", meta.MinLSN, meta.MaxLSN)
	}

	r, err := OpenBlock(filepath.Join(dir, "blocks", meta.ID))
	if err != nil {
		t.Fatalf("OpenBlock: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	gotMeta := r.Meta()
	if gotMeta.ID != meta.ID || gotMeta.Version != FormatVersion {
		t.Fatalf("meta mismatch: %+v", gotMeta)
	}

	var gotLogs []*model.LogEntry
	if err := r.ReadLogs(0, 0, func(entry *model.LogEntry) (bool, error) {
		gotLogs = append(gotLogs, entry)
		return true, nil
	}); err != nil {
		t.Fatalf("ReadLogs: %v", err)
	}
	if len(gotLogs) != 12 {
		t.Fatalf("ReadLogs got %d, want 12", len(gotLogs))
	}
	for i := 1; i < len(gotLogs); i++ {
		if gotLogs[i].Timestamp < gotLogs[i-1].Timestamp {
			t.Fatalf("logs not sorted at %d", i)
		}
	}

	var gotSpans []*model.Span
	if err := r.ReadSpans(0, 0, func(span *model.Span) (bool, error) {
		gotSpans = append(gotSpans, span)
		return true, nil
	}); err != nil {
		t.Fatalf("ReadSpans: %v", err)
	}
	if len(gotSpans) != 12 {
		t.Fatalf("ReadSpans got %d, want 12", len(gotSpans))
	}

	minTime := logs[4].Timestamp
	maxTime := logs[7].Timestamp
	r.logChunksDecoded = 0
	var ranged []*model.LogEntry
	if err := r.ReadLogs(minTime, maxTime, func(entry *model.LogEntry) (bool, error) {
		ranged = append(ranged, entry)
		return true, nil
	}); err != nil {
		t.Fatalf("ReadLogs range: %v", err)
	}
	if len(ranged) != 4 {
		t.Fatalf("ranged logs = %d, want 4", len(ranged))
	}
	if r.logChunksDecoded != 1 {
		t.Fatalf("decoded log chunks = %d, want 1", r.logChunksDecoded)
	}

	spanMin := spans[4].StartTime
	spanMax := spans[7].StartTime
	r.spanChunksDecoded = 0
	var rangedSpans []*model.Span
	if err := r.ReadSpans(spanMin, spanMax, func(span *model.Span) (bool, error) {
		rangedSpans = append(rangedSpans, span)
		return true, nil
	}); err != nil {
		t.Fatalf("ReadSpans range: %v", err)
	}
	if len(rangedSpans) != 4 {
		t.Fatalf("ranged spans = %d, want 4", len(rangedSpans))
	}
	if r.spanChunksDecoded != 1 {
		t.Fatalf("decoded span chunks = %d, want 1", r.spanChunksDecoded)
	}
}

func TestGetTraceDecodesOnlyRelevantChunks(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	spans := make([]*model.Span, 0, 6)
	traces := make([]model.TraceID, 3)
	for i := 0; i < 3; i++ {
		traces[i] = testTraceID(byte(i + 1))
		for j := 0; j < 2; j++ {
			span := sampleSpan(int64(1000 + i*10 + j))
			span.TraceID = traces[i]
			span.SpanID = testSpanID(byte(i*2 + j + 1))
			spans = append(spans, span)
		}
	}

	meta, err := WriteBlock(dir, WriteInput{Spans: spans, ChunkSize: 2})
	if err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	r, err := OpenBlock(filepath.Join(dir, "blocks", meta.ID))
	if err != nil {
		t.Fatalf("OpenBlock: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	r.spanChunksDecoded = 0
	got, err := r.GetTrace(traces[1])
	if err != nil {
		t.Fatalf("GetTrace: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("GetTrace got %d spans, want 2", len(got))
	}
	for _, span := range got {
		if span.TraceID != traces[1] {
			t.Fatalf("unexpected trace %s", span.TraceID)
		}
	}
	if r.spanChunksDecoded != 1 {
		t.Fatalf("decoded span chunks = %d, want 1", r.spanChunksDecoded)
	}
}

func TestCompressionRatio(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	logs := make([]*model.LogEntry, 0, 2000)
	for i := 0; i < 2000; i++ {
		entry := sampleLog(int64(1_700_000_000_000_000_000 + i))
		entry.Body = "checkout completed successfully for order"
		entry.Service = "checkout"
		logs = append(logs, entry)
	}
	meta, err := WriteBlock(dir, WriteInput{Logs: logs, ChunkSize: 256})
	if err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if meta.CompressedBytes >= meta.UncompressedBytes {
		t.Fatalf("compressed %d >= uncompressed %d", meta.CompressedBytes, meta.UncompressedBytes)
	}
	if meta.CompressedBytes*2 >= meta.UncompressedBytes {
		t.Fatalf("weak compression: compressed=%d uncompressed=%d", meta.CompressedBytes, meta.UncompressedBytes)
	}
}

func TestListBlocksIgnoresTempDirs(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	first, err := WriteBlock(dir, WriteInput{
		ID:   "00000000000003e8-0000000000000001",
		Logs: []*model.LogEntry{sampleLog(1000)},
	})
	if err != nil {
		t.Fatalf("WriteBlock first: %v", err)
	}
	second, err := WriteBlock(dir, WriteInput{
		ID:   "00000000000007d0-0000000000000002",
		Logs: []*model.LogEntry{sampleLog(2000)},
	})
	if err != nil {
		t.Fatalf("WriteBlock second: %v", err)
	}

	tmp := filepath.Join(dir, "blocks", "0000000000000bb8-0000000000000003.tmp")
	if err = os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatalf("mkdir tmp: %v", err)
	}
	if err = os.WriteFile(filepath.Join(tmp, "meta.json"), []byte(`{"ID":"partial"}`), 0o644); err != nil {
		t.Fatalf("write tmp meta: %v", err)
	}

	listed, err := ListBlocks(dir)
	if err != nil {
		t.Fatalf("ListBlocks: %v", err)
	}
	if len(listed) != 2 {
		t.Fatalf("ListBlocks got %d, want 2", len(listed))
	}
	if listed[0].ID != first.ID || listed[1].ID != second.ID {
		t.Fatalf("ListBlocks order = %s, %s", listed[0].ID, listed[1].ID)
	}
}

func TestCorruptionDetection(t *testing.T) {
	t.Parallel()

	cases := []string{logsFileName, spansFileName, metaFileName}
	for _, name := range cases {
		name := name
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			meta, err := WriteBlock(dir, WriteInput{
				Logs:  []*model.LogEntry{sampleLog(1000)},
				Spans: []*model.Span{sampleSpan(1000)},
			})
			if err != nil {
				t.Fatalf("WriteBlock: %v", err)
			}
			path := filepath.Join(dir, "blocks", meta.ID, name)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			data[len(data)/2] ^= 0xff
			if err = os.WriteFile(path, data, 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			_, err = OpenBlock(filepath.Join(dir, "blocks", meta.ID))
			if !errors.Is(err, ErrCorruptBlock) {
				t.Fatalf("OpenBlock error = %v, want ErrCorruptBlock", err)
			}
		})
	}
}

func TestEmptyBlockAndDelete(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	if _, err := WriteBlock(dir, WriteInput{}); !errors.Is(err, ErrEmptyBlock) {
		t.Fatalf("empty WriteBlock = %v, want ErrEmptyBlock", err)
	}

	meta, err := WriteBlock(dir, WriteInput{Logs: []*model.LogEntry{sampleLog(1000)}})
	if err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}
	if err := DeleteBlock(dir, meta.ID); err != nil {
		t.Fatalf("DeleteBlock: %v", err)
	}
	if _, err := OpenBlock(filepath.Join(dir, "blocks", meta.ID)); !errors.Is(err, ErrBlockNotFound) {
		t.Fatalf("OpenBlock after delete = %v, want ErrBlockNotFound", err)
	}
	if err := DeleteBlock(dir, meta.ID); !errors.Is(err, ErrBlockNotFound) {
		t.Fatalf("DeleteBlock missing = %v, want ErrBlockNotFound", err)
	}
}

func sampleRecords(logN, spanN int) ([]*model.LogEntry, []*model.Span) {
	logs := make([]*model.LogEntry, logN)
	spans := make([]*model.Span, spanN)
	for i := 0; i < logN; i++ {
		logs[i] = sampleLog(int64(1000 + i))
	}
	for i := 0; i < spanN; i++ {
		spans[i] = sampleSpan(int64(1000 + i))
		spans[i].SpanID = testSpanID(byte(i + 1))
	}
	return logs, spans
}

func sampleLog(ts int64) *model.LogEntry {
	return &model.LogEntry{
		Timestamp:         ts,
		ObservedTimestamp: ts + 10,
		Severity:          model.SeverityInfo,
		Service:           "checkout",
		Body:              "payment accepted",
		TraceID:           testTraceID(1),
		SpanID:            testSpanID(1),
		Labels:            model.NewLabels("env", "prod"),
		Attributes:        map[string]string{"http.method": "POST"},
	}
}

func sampleSpan(ts int64) *model.Span {
	return &model.Span{
		TraceID:       testTraceID(1),
		SpanID:        testSpanID(1),
		ParentSpanID:  testSpanID(9),
		Name:          "POST /checkout",
		Service:       "checkout",
		Kind:          model.SpanKindServer,
		StartTime:     ts,
		EndTime:       ts + 25,
		StatusCode:    model.SpanStatusOk,
		StatusMessage: "ok",
		Labels:        model.NewLabels("env", "prod"),
		Attributes:    map[string]string{"http.status": "200"},
		Events: []model.SpanEvent{{
			Timestamp:  ts + 5,
			Name:       "db",
			Attributes: map[string]string{"stmt": "insert"},
		}},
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
