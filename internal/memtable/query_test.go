package memtable

import (
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func seedQueryTable(t *testing.T) *Table {
	t.Helper()
	tbl := mustTable(t, Options{ShardCount: 4, MaxBytes: 1 << 30})
	base := int64(1_700_000_000_000_000_000)

	info := sampleLog("order accepted", base+10, model.NewLabels("env", "prod", "svc", "api"))
	info.Severity = model.SeverityInfo
	warn := sampleLog("order delayed", base+20, model.NewLabels("env", "prod", "svc", "worker"))
	warn.Severity = model.SeverityWarn
	errLog := sampleLog("order failed", base+30, model.NewLabels("env", "dev", "svc", "api"))
	errLog.Severity = model.SeverityError
	if err := tbl.InsertLog(&info, 1); err != nil {
		t.Fatal(err)
	}
	if err := tbl.InsertLog(&warn, 2); err != nil {
		t.Fatal(err)
	}
	if err := tbl.InsertLog(&errLog, 3); err != nil {
		t.Fatal(err)
	}

	traceA := mustTrace(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	traceB := mustTrace(t, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	fast := sampleSpan("GET /ok", base+10, traceA, mustSpanID(t, "1111111111111111"))
	fast.EndTime = fast.StartTime + 50
	slow := sampleSpan("POST /pay", base+20, traceA, mustSpanID(t, "2222222222222222"))
	slow.EndTime = slow.StartTime + 500
	slow.Service = "payments"
	slow.StatusCode = model.SpanStatusError
	other := sampleSpan("GET /ok", base+40, traceB, mustSpanID(t, "3333333333333333"))
	other.EndTime = other.StartTime + 80
	if err := tbl.InsertSpan(&fast, 4); err != nil {
		t.Fatal(err)
	}
	if err := tbl.InsertSpan(&slow, 5); err != nil {
		t.Fatal(err)
	}
	if err := tbl.InsertSpan(&other, 6); err != nil {
		t.Fatal(err)
	}
	return tbl
}

func TestQueryLogsFilters(t *testing.T) {
	t.Parallel()

	tbl := seedQueryTable(t)
	base := int64(1_700_000_000_000_000_000)

	all := tbl.QueryLogs(LogFilter{})
	if len(all) != 3 {
		t.Fatalf("all logs = %d", len(all))
	}

	window := tbl.QueryLogs(LogFilter{Start: base + 15, End: base + 25})
	if len(window) != 1 || window[0].Body != "order delayed" {
		t.Fatalf("time window = %+v", bodies(window))
	}

	minWarn := model.SeverityWarn
	sev := tbl.QueryLogs(LogFilter{MinSeverity: &minWarn})
	if len(sev) != 2 {
		t.Fatalf("min severity = %v", bodies(sev))
	}

	labels := tbl.QueryLogs(LogFilter{Labels: model.NewLabels("svc", "api")})
	if len(labels) != 2 {
		t.Fatalf("label match = %v", bodies(labels))
	}

	msg := tbl.QueryLogs(LogFilter{MessageContains: "failed"})
	if len(msg) != 1 || msg[0].Severity != model.SeverityError {
		t.Fatalf("message match = %v", bodies(msg))
	}

	limited := tbl.QueryLogs(LogFilter{Limit: 2})
	if len(limited) != 2 || limited[0].Body != "order accepted" {
		t.Fatalf("limit = %v", bodies(limited))
	}
}

func TestQuerySpansAndGetTrace(t *testing.T) {
	t.Parallel()

	tbl := seedQueryTable(t)
	base := int64(1_700_000_000_000_000_000)
	traceA := mustTrace(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")

	all := tbl.QuerySpans(SpanFilter{})
	if len(all) != 3 {
		t.Fatalf("all spans = %d", len(all))
	}

	byTrace := tbl.QuerySpans(SpanFilter{TraceID: traceA})
	if len(byTrace) != 2 {
		t.Fatalf("trace filter = %d", len(byTrace))
	}

	byService := tbl.QuerySpans(SpanFilter{Service: "payments"})
	if len(byService) != 1 || byService[0].Name != "POST /pay" {
		t.Fatalf("service filter = %+v", names(byService))
	}

	byOp := tbl.QuerySpans(SpanFilter{Operation: "GET /ok"})
	if len(byOp) != 2 {
		t.Fatalf("operation filter = %v", names(byOp))
	}

	slow := tbl.QuerySpans(SpanFilter{MinDuration: 100})
	if len(slow) != 1 || slow[0].Name != "POST /pay" {
		t.Fatalf("duration filter = %v", names(slow))
	}

	errCode := model.SpanStatusError
	failed := tbl.QuerySpans(SpanFilter{StatusCode: &errCode})
	if len(failed) != 1 {
		t.Fatalf("status filter = %d", len(failed))
	}

	window := tbl.QuerySpans(SpanFilter{Start: base + 15, End: base + 30, Limit: 1})
	if len(window) != 1 || window[0].Name != "POST /pay" {
		t.Fatalf("span window = %v", names(window))
	}

	trace := tbl.GetTrace(traceA)
	if len(trace) != 2 {
		t.Fatalf("GetTrace = %d", len(trace))
	}
	if trace[0].Name != "GET /ok" || trace[1].Name != "POST /pay" {
		t.Fatalf("GetTrace order = %v", names(trace))
	}
	if tbl.GetTrace(model.TraceID{}) != nil {
		t.Fatal("zero trace id should return nil")
	}
}

func TestQueryOnFrozenSnapshot(t *testing.T) {
	t.Parallel()

	tbl := seedQueryTable(t)
	snap := tbl.Freeze()
	base := int64(1_700_000_000_000_000_000)
	traceA := mustTrace(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")

	logs := snap.QueryLogs(LogFilter{MessageContains: "order", Limit: 2})
	if len(logs) != 2 {
		t.Fatalf("snapshot logs = %d", len(logs))
	}
	if logs[0].Timestamp > logs[1].Timestamp {
		t.Fatal("snapshot logs should be sorted")
	}

	spans := snap.QuerySpans(SpanFilter{Start: base + 1, Service: "checkout"})
	if len(spans) != 2 {
		t.Fatalf("snapshot spans = %v", names(spans))
	}

	got := snap.GetTrace(traceA)
	if len(got) != 2 {
		t.Fatalf("snapshot GetTrace = %d", len(got))
	}

	// Table queries remain available after freeze.
	if len(tbl.QueryLogs(LogFilter{})) != 3 {
		t.Fatal("frozen table should still answer log queries")
	}
	if len(tbl.GetTrace(traceA)) != 2 {
		t.Fatal("frozen table should still answer GetTrace")
	}
}

func bodies(logs []*model.LogEntry) []string {
	out := make([]string, len(logs))
	for i, e := range logs {
		out[i] = e.Body
	}
	return out
}

func names(spans []*model.Span) []string {
	out := make([]string, len(spans))
	for i, s := range spans {
		out[i] = s.Name
	}
	return out
}
