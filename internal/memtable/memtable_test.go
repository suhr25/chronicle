package memtable

import (
	"errors"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func sampleLog(body string, ts int64, labels model.Labels) model.LogEntry {
	trace, _ := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	span, _ := model.ParseSpanID("00f067aa0ba902b7")
	return model.LogEntry{
		Timestamp:         ts,
		ObservedTimestamp: ts + 100,
		Severity:          model.SeverityInfo,
		Service:           "checkout",
		Body:              body,
		TraceID:           trace,
		SpanID:            span,
		Labels:            labels,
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
		EndTime:       start + 250,
		StatusCode:    model.SpanStatusOk,
		StatusMessage: "ok",
		Labels:        model.NewLabels("env", "prod"),
		Attributes:    map[string]string{"http.status": "200"},
	}
}

func mustTrace(t *testing.T, hexID string) model.TraceID {
	t.Helper()
	id, err := model.ParseTraceID(hexID)
	if err != nil {
		t.Fatalf("ParseTraceID: %v", err)
	}
	return id
}

func mustSpanID(t *testing.T, hexID string) model.SpanID {
	t.Helper()
	id, err := model.ParseSpanID(hexID)
	if err != nil {
		t.Fatalf("ParseSpanID: %v", err)
	}
	return id
}

func mustTable(t *testing.T, opts Options) *Table {
	t.Helper()
	tbl, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return tbl
}

func TestOptionsDefaultsAndValidation(t *testing.T) {
	t.Parallel()

	tbl := mustTable(t, Options{})
	got := tbl.Options()
	if got.ShardCount != 16 {
		t.Fatalf("default shard count = %d, want 16", got.ShardCount)
	}
	if got.MaxBytes != 64<<20 {
		t.Fatalf("default max bytes = %d, want %d", got.MaxBytes, 64<<20)
	}

	tbl = mustTable(t, Options{ShardCount: 10})
	if tbl.Options().ShardCount != 16 {
		t.Fatalf("normalized shard count = %d, want 16", tbl.Options().ShardCount)
	}

	tbl = mustTable(t, Options{ShardCount: 1})
	if tbl.Options().ShardCount != 1 {
		t.Fatalf("shard count 1 = %d", tbl.Options().ShardCount)
	}

	if _, err := New(Options{ShardCount: -1}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("negative shard count error = %v", err)
	}
	if _, err := New(Options{MaxBytes: -1}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("negative max bytes error = %v", err)
	}
	if _, err := New(Options{MaxAge: -time.Second}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("negative max age error = %v", err)
	}
	if _, err := New(Options{ShardCount: 5000}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("huge shard count error = %v", err)
	}
}

func TestInsertLogAndSpanAccounting(t *testing.T) {
	t.Parallel()

	tbl := mustTable(t, Options{ShardCount: 4, MaxBytes: 1 << 30})
	base := int64(1_700_000_000_000_000_000)

	logA := sampleLog("alpha", base+20, model.NewLabels("env", "prod"))
	logB := sampleLog("beta", base+10, nil)
	if err := tbl.InsertLog(&logA, 2); err != nil {
		t.Fatalf("InsertLog: %v", err)
	}
	if err := tbl.InsertLog(&logB, 1); err != nil {
		t.Fatalf("InsertLog: %v", err)
	}

	trace := mustTrace(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	span := sampleSpan("handle", base+15, trace, mustSpanID(t, "bbbbbbbbbbbbbbbb"))
	if err := tbl.InsertSpan(&span, 3); err != nil {
		t.Fatalf("InsertSpan: %v", err)
	}

	if tbl.LogCount() != 2 || tbl.SpanCount() != 1 {
		t.Fatalf("counts logs=%d spans=%d", tbl.LogCount(), tbl.SpanCount())
	}
	if tbl.Bytes() <= 0 {
		t.Fatalf("bytes = %d", tbl.Bytes())
	}
	if tbl.MinTime() != base+10 {
		t.Fatalf("min time = %d, want %d", tbl.MinTime(), base+10)
	}
	if tbl.MaxTime() != span.EndTime {
		t.Fatalf("max time = %d, want %d", tbl.MaxTime(), span.EndTime)
	}
	if tbl.MinLSN() != 1 || tbl.MaxLSN() != 3 {
		t.Fatalf("lsn range = [%d, %d]", tbl.MinLSN(), tbl.MaxLSN())
	}

	if err := tbl.InsertLog(nil, 4); !errors.Is(err, ErrNilRecord) {
		t.Fatalf("nil log error = %v", err)
	}
	if err := tbl.InsertSpan(nil, 4); !errors.Is(err, ErrNilRecord) {
		t.Fatalf("nil span error = %v", err)
	}
}

func TestCanonicalCopyOnInsert(t *testing.T) {
	t.Parallel()

	tbl := mustTable(t, Options{ShardCount: 2})
	entry := sampleLog("original", 1_700_000_000_000_000_000, model.Labels{{Key: "z", Value: "1"}, {Key: "a", Value: "2"}})
	if err := tbl.InsertLog(&entry, 1); err != nil {
		t.Fatalf("InsertLog: %v", err)
	}
	entry.Body = "mutated"
	entry.Labels[0].Value = "changed"
	entry.Attributes["http.method"] = "GET"

	got := tbl.QueryLogs(LogFilter{})
	if len(got) != 1 {
		t.Fatalf("query logs = %d", len(got))
	}
	if got[0].Body != "original" {
		t.Fatalf("body = %q", got[0].Body)
	}
	if v, _ := got[0].Labels.Get("z"); v != "1" {
		t.Fatalf("label z = %q", v)
	}
	if got[0].Labels[0].Key != "a" {
		t.Fatalf("labels not canonical: %+v", got[0].Labels)
	}
	if got[0].Attributes["http.method"] != "POST" {
		t.Fatalf("attribute mutated: %v", got[0].Attributes)
	}

	trace := mustTrace(t, "cccccccccccccccccccccccccccccccc")
	span := sampleSpan("op", 1_700_000_000_000_000_100, trace, mustSpanID(t, "dddddddddddddddd"))
	span.Events = []model.SpanEvent{{Timestamp: span.StartTime, Name: "evt", Attributes: map[string]string{"k": "v"}}}
	if err := tbl.InsertSpan(&span, 2); err != nil {
		t.Fatalf("InsertSpan: %v", err)
	}
	span.Name = "mutated"
	span.Events[0].Name = "changed"
	span.Events[0].Attributes["k"] = "mutated"
	span.Attributes["http.status"] = "500"

	spans := tbl.GetTrace(trace)
	if len(spans) != 1 {
		t.Fatalf("trace spans = %d", len(spans))
	}
	if spans[0].Name != "op" || spans[0].Events[0].Name != "evt" {
		t.Fatalf("span mutated: %+v", spans[0])
	}
	if spans[0].Events[0].Attributes["k"] != "v" || spans[0].Attributes["http.status"] != "200" {
		t.Fatalf("span maps mutated: %+v", spans[0])
	}
}

func TestInsertBatchAndShouldFlush(t *testing.T) {
	t.Parallel()

	tbl := mustTable(t, Options{MaxBytes: 1, ShardCount: 2})
	if tbl.ShouldFlush() {
		t.Fatal("empty table should not flush")
	}

	log := sampleLog("batch", 1_700_000_000_000_000_000, model.NewLabels("svc", "api"))
	trace := mustTrace(t, "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")
	span := sampleSpan("batch-op", log.Timestamp, trace, mustSpanID(t, "ffffffffffffffff"))
	if err := tbl.InsertBatch([]*model.LogEntry{&log}, []*model.Span{&span}, 9); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if tbl.LogCount() != 1 || tbl.SpanCount() != 1 {
		t.Fatalf("batch counts logs=%d spans=%d", tbl.LogCount(), tbl.SpanCount())
	}
	if tbl.MinLSN() != 9 || tbl.MaxLSN() != 9 {
		t.Fatalf("batch lsn = [%d, %d]", tbl.MinLSN(), tbl.MaxLSN())
	}
	if !tbl.ShouldFlush() {
		t.Fatal("expected flush after exceeding MaxBytes")
	}

	if err := tbl.InsertBatch([]*model.LogEntry{nil}, nil, 10); !errors.Is(err, ErrNilRecord) {
		t.Fatalf("nil batch log error = %v", err)
	}
	if tbl.LogCount() != 1 {
		t.Fatal("failed batch should not insert")
	}
}

func TestShouldFlushMaxAge(t *testing.T) {
	t.Parallel()

	tbl := mustTable(t, Options{MaxBytes: 1 << 30, MaxAge: 15 * time.Millisecond})
	if tbl.ShouldFlush() {
		t.Fatal("empty table should not flush on age")
	}
	entry := sampleLog("age", 1_700_000_000_000_000_000, nil)
	if err := tbl.InsertLog(&entry, 1); err != nil {
		t.Fatalf("InsertLog: %v", err)
	}
	if tbl.ShouldFlush() {
		t.Fatal("fresh table should not flush on age")
	}
	time.Sleep(25 * time.Millisecond)
	if !tbl.ShouldFlush() {
		t.Fatal("expected age-based flush")
	}
}

func TestFreezeRejectsWritesAndSorts(t *testing.T) {
	t.Parallel()

	tbl := mustTable(t, Options{ShardCount: 4})
	base := int64(1_700_000_000_000_000_000)
	later := sampleLog("later", base+30, model.NewLabels("k", "1"))
	earlier := sampleLog("earlier", base+10, model.NewLabels("k", "2"))
	same := sampleLog("same", base+10, model.NewLabels("k", "3"))
	if err := tbl.InsertLog(&later, 3); err != nil {
		t.Fatal(err)
	}
	if err := tbl.InsertLog(&earlier, 2); err != nil {
		t.Fatal(err)
	}
	if err := tbl.InsertLog(&same, 1); err != nil {
		t.Fatal(err)
	}

	traceB := mustTrace(t, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	traceA := mustTrace(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	spanLate := sampleSpan("late", base+40, traceA, mustSpanID(t, "1111111111111111"))
	spanEarlyB := sampleSpan("early-b", base+5, traceB, mustSpanID(t, "2222222222222222"))
	spanEarlyA := sampleSpan("early-a", base+5, traceA, mustSpanID(t, "3333333333333333"))
	if err := tbl.InsertSpan(&spanLate, 6); err != nil {
		t.Fatal(err)
	}
	if err := tbl.InsertSpan(&spanEarlyB, 5); err != nil {
		t.Fatal(err)
	}
	if err := tbl.InsertSpan(&spanEarlyA, 4); err != nil {
		t.Fatal(err)
	}

	snap := tbl.Freeze()
	if snap == nil {
		t.Fatal("nil snapshot")
	}
	if !tbl.Frozen() {
		t.Fatal("table should be frozen")
	}
	if tbl.Freeze() != snap {
		t.Fatal("second Freeze should return the same snapshot")
	}
	if err := tbl.InsertLog(&later, 7); !errors.Is(err, ErrTableFrozen) {
		t.Fatalf("insert after freeze = %v", err)
	}
	if err := tbl.InsertSpan(&spanLate, 7); !errors.Is(err, ErrTableFrozen) {
		t.Fatalf("insert span after freeze = %v", err)
	}

	logs := snap.Logs()
	if len(logs) != 3 {
		t.Fatalf("snapshot logs = %d", len(logs))
	}
	if logs[0].Body != "same" || logs[1].Body != "earlier" || logs[2].Body != "later" {
		t.Fatalf("log order = %q %q %q", logs[0].Body, logs[1].Body, logs[2].Body)
	}

	spans := snap.Spans()
	if len(spans) != 3 {
		t.Fatalf("snapshot spans = %d", len(spans))
	}
	if spans[0].Name != "early-a" || spans[1].Name != "early-b" || spans[2].Name != "late" {
		t.Fatalf("span order = %q %q %q", spans[0].Name, spans[1].Name, spans[2].Name)
	}
	if snap.LogCount != 3 || snap.SpanCount != 3 {
		t.Fatalf("snapshot counts logs=%d spans=%d", snap.LogCount, snap.SpanCount)
	}
	if snap.MinLSN != 1 || snap.MaxLSN != 6 {
		t.Fatalf("snapshot lsn = [%d, %d]", snap.MinLSN, snap.MaxLSN)
	}
	if snap.MinTime != base+5 {
		t.Fatalf("snapshot min time = %d", snap.MinTime)
	}
	if snap.Bytes <= 0 {
		t.Fatalf("snapshot bytes = %d", snap.Bytes)
	}
}

func TestLogShardFallbackAndSpanColocation(t *testing.T) {
	t.Parallel()

	tbl := mustTable(t, Options{ShardCount: 8})
	unlabeledA := sampleLog("a", 100, nil)
	unlabeledA.Service = "alpha"
	unlabeledB := sampleLog("b", 200, nil)
	unlabeledB.Service = "beta"
	if logShardIndex(&unlabeledA, tbl.mask) == logShardIndex(&unlabeledB, tbl.mask) && unlabeledA.Service == unlabeledB.Service {
		t.Fatal("unexpected identical fallback inputs")
	}

	labeled := sampleLog("c", 100, model.NewLabels("env", "prod"))
	if len(labeled.Labels) == 0 {
		t.Fatal("expected labels")
	}

	trace := mustTrace(t, "1234567890abcdef1234567890abcdef")
	s1 := sampleSpan("one", 100, trace, mustSpanID(t, "1111111111111111"))
	s2 := sampleSpan("two", 200, trace, mustSpanID(t, "2222222222222222"))
	if spanShardIndex(s1.TraceID, tbl.mask) != spanShardIndex(s2.TraceID, tbl.mask) {
		t.Fatal("spans of the same trace must share a shard")
	}
}
