package query

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
)

func TestExecuteLogsAcrossMemtableAndBlocks(t *testing.T) {
	t.Parallel()

	eng, qe := openQueryEngine(t)
	ctx := context.Background()

	writeLog(t, eng, logFixture("api", "prod", "/v1/a", "alpha", 1_700_000_000_000_000_100, model.SeverityInfo, "10"))
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	writeLog(t, eng, logFixture("api", "prod", "/v1/b", "bravo timeout", 1_700_000_000_000_000_200, model.SeverityError, "20"))
	writeLog(t, eng, logFixture("web", "dev", "/health", "charlie", 1_700_000_000_000_000_300, model.SeverityWarn, "5"))

	res, err := qe.Execute(ctx, Request{
		Query: `logs service="api" env="prod" path=~"/v1/.*" ~"timeout" severity>=error`,
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.Logs) != 1 || res.Logs[0].Body != "bravo timeout" {
		t.Fatalf("logs = %+v", logBodies(res.Logs))
	}
	if res.Stats.RowsMatched != 1 {
		t.Fatalf("RowsMatched = %d", res.Stats.RowsMatched)
	}
	if res.Stats.Duration <= 0 {
		t.Fatal("expected positive duration")
	}
}

func TestExecuteTimeRangePrunesBlocks(t *testing.T) {
	t.Parallel()

	eng, qe := openQueryEngine(t)
	ctx := context.Background()

	writeLog(t, eng, logFixture("api", "prod", "/v1/old", "old", 1_700_000_000_000_000_100, model.SeverityInfo, "1"))
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("Flush old: %v", err)
	}
	writeLog(t, eng, logFixture("api", "prod", "/v1/new", "new timeout", 1_700_000_000_000_100_000, model.SeverityError, "2"))
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("Flush new: %v", err)
	}

	res, err := qe.Execute(ctx, Request{
		Query: `logs ~"timeout"`,
		Start: 1_700_000_000_000_050_000,
		End:   1_700_000_000_000_200_000,
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Stats.BlocksPruned == 0 {
		t.Fatalf("expected BlocksPruned > 0, stats=%+v", res.Stats)
	}
	if res.Stats.BlocksTotal < 2 {
		t.Fatalf("BlocksTotal = %d, want >= 2", res.Stats.BlocksTotal)
	}
	if len(res.Logs) != 1 || res.Logs[0].Body != "new timeout" {
		t.Fatalf("logs = %+v", logBodies(res.Logs))
	}
}

func TestExecuteBooleanAndSpans(t *testing.T) {
	t.Parallel()

	eng, qe := openQueryEngine(t)
	ctx := context.Background()

	writeSpan(t, eng, spanFixture("checkout", "GET /v1/pay", 1_700_000_000_000_000_100, 250*time.Millisecond, model.SpanStatusError, 1))
	writeSpan(t, eng, spanFixture("checkout", "GET /health", 1_700_000_000_000_000_200, 20*time.Millisecond, model.SpanStatusOk, 2))
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	writeSpan(t, eng, spanFixture("api", "POST /v1/pay", 1_700_000_000_000_000_300, 400*time.Millisecond, model.SpanStatusError, 3))

	res, err := qe.Execute(ctx, Request{
		Query:  `spans (service="checkout" or service="api") and duration>200ms and not name=~".*health.*"`,
		Target: cql.TargetSpans,
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.Spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(res.Spans))
	}
	if res.Spans[0].Name != "GET /v1/pay" || res.Spans[1].Name != "POST /v1/pay" {
		t.Fatalf("span names = %q, %q", res.Spans[0].Name, res.Spans[1].Name)
	}
}

func TestExecuteAggregations(t *testing.T) {
	t.Parallel()

	eng, qe := openQueryEngine(t)
	ctx := context.Background()
	writeLog(t, eng, logFixture("api", "prod", "/v1/a", "a", 100, model.SeverityInfo, "10"))
	writeLog(t, eng, logFixture("api", "prod", "/v1/b", "b", 200, model.SeverityError, "30"))
	writeLog(t, eng, logFixture("web", "prod", "/v1/c", "c", 300, model.SeverityWarn, "20"))
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	count := mustExec(t, qe, `logs | count by (service) | sort desc`)
	if len(count.Aggregates) != 2 {
		t.Fatalf("count groups = %+v", count.Aggregates)
	}
	if count.Aggregates[0].Value != 2 || labelValue(count.Aggregates[0], "service") != "api" {
		t.Fatalf("top count = %+v", count.Aggregates[0])
	}

	rate := mustExec(t, qe, `logs service="api" | rate(10s)`)
	if len(rate.Aggregates) != 1 || rate.Aggregates[0].Value != 0.2 {
		t.Fatalf("rate = %+v", rate.Aggregates)
	}

	sum := mustExec(t, qe, `logs | sum(bytes) by (service)`)
	if aggBy(sum, "api") != 40 || aggBy(sum, "web") != 20 {
		t.Fatalf("sum = %+v", sum.Aggregates)
	}
	avg := mustExec(t, qe, `logs service="api" | avg(bytes)`)
	if len(avg.Aggregates) != 1 || avg.Aggregates[0].Value != 20 {
		t.Fatalf("avg = %+v", avg.Aggregates)
	}
	minRes := mustExec(t, qe, `logs | min(bytes)`)
	if minRes.Aggregates[0].Value != 10 {
		t.Fatalf("min = %+v", minRes.Aggregates)
	}
	maxRes := mustExec(t, qe, `logs | max(bytes)`)
	if maxRes.Aggregates[0].Value != 30 {
		t.Fatalf("max = %+v", maxRes.Aggregates)
	}

	writeSpan(t, eng, spanFixture("checkout", "op-a", 400, 10*time.Millisecond, model.SpanStatusOk, 11))
	writeSpan(t, eng, spanFixture("checkout", "op-b", 500, 20*time.Millisecond, model.SpanStatusOk, 12))
	writeSpan(t, eng, spanFixture("checkout", "op-c", 600, 30*time.Millisecond, model.SpanStatusError, 13))
	writeSpan(t, eng, spanFixture("checkout", "op-d", 700, 40*time.Millisecond, model.SpanStatusError, 14))
	writeSpan(t, eng, spanFixture("checkout", "op-e", 800, 50*time.Millisecond, model.SpanStatusError, 15))

	for _, query := range []string{
		`spans | p50(duration)`,
		`spans | p90(duration)`,
		`spans | p95(duration)`,
		`spans | p99(duration)`,
	} {
		res := mustExec(t, qe, query)
		if len(res.Aggregates) != 1 || res.Aggregates[0].Value <= 0 {
			t.Fatalf("%s = %+v", query, res.Aggregates)
		}
	}
	p50 := mustExec(t, qe, `spans | p50(duration)`)
	if p50.Aggregates[0].Value != float64(30*time.Millisecond) {
		t.Fatalf("p50 = %v, want %v", p50.Aggregates[0].Value, float64(30*time.Millisecond))
	}

	top := mustExec(t, qe, `logs | top 1 by (service)`)
	if len(top.Aggregates) != 1 || labelValue(top.Aggregates[0], "service") != "api" {
		t.Fatalf("top = %+v", top.Aggregates)
	}

	sorted := mustExec(t, qe, `logs | sort bytes desc | limit 2`)
	if len(sorted.Logs) != 2 || sorted.Logs[0].Labels.String() == "" {
		t.Fatalf("sorted logs = %+v", sorted.Logs)
	}
	if got, _ := sorted.Logs[0].Labels.Get("bytes"); got != "30" {
		t.Fatalf("first sorted bytes = %q", got)
	}
	if !sorted.Stats.Truncated {
		t.Fatal("expected truncated sort/limit result")
	}
}

func TestExecuteDefaultLimitAndCancellation(t *testing.T) {
	t.Parallel()

	eng, qe := openQueryEngine(t)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		writeLog(t, eng, logFixture("api", "prod", "/v1/a", "row", int64(100+i), model.SeverityInfo, "1"))
	}

	limited := New(eng, Options{DefaultLimit: 2})
	res, err := limited.Execute(ctx, Request{Query: `logs`})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.Logs) != 2 || !res.Stats.Truncated {
		t.Fatalf("default limit logs=%d truncated=%v", len(res.Logs), res.Stats.Truncated)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := qe.Execute(canceled, Request{Query: `logs`}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled error = %v", err)
	}

	if _, err := qe.Execute(ctx, Request{Query: `logs | limit 0`}); err == nil {
		t.Fatal("expected parse error for limit 0")
	}
	if _, err := qe.Execute(ctx, Request{Query: `@@@`}); err == nil {
		t.Fatal("expected parse error")
	}
	if _, err := (*Engine)(nil).Execute(ctx, Request{Query: `logs`}); !errors.Is(err, ErrNilEngine) {
		t.Fatalf("nil engine error = %v", err)
	}
}

func openQueryEngine(t *testing.T) (*storage.Engine, *Engine) {
	t.Helper()
	eng, err := storage.Open(storage.Config{
		DataDir:        t.TempDir(),
		FlushThreshold: 64 << 20,
		FlushInterval:  -1,
		WALSyncMode:    storage.WALSyncAlways,
		WALSegmentSize: 64 << 10,
		ShardCount:     4,
		FlushOnClose:   storage.Bool(true),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	return eng, New(eng, Options{DefaultLimit: 100})
}

func writeLog(t *testing.T, eng *storage.Engine, entry model.LogEntry) {
	t.Helper()
	if err := eng.AppendLog(context.Background(), entry); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
}

func writeSpan(t *testing.T, eng *storage.Engine, span model.Span) {
	t.Helper()
	if err := eng.AppendSpan(context.Background(), span); err != nil {
		t.Fatalf("AppendSpan: %v", err)
	}
}

func logFixture(service, env, path, body string, ts int64, sev model.Severity, bytes string) model.LogEntry {
	return model.LogEntry{
		Timestamp:         ts,
		ObservedTimestamp: ts + 1,
		Severity:          sev,
		Service:           service,
		Body:              body,
		TraceID:           testTraceID(1),
		SpanID:            testSpanID(1),
		Labels:            model.NewLabels("env", env, "path", path, "bytes", bytes),
	}
}

func spanFixture(service, name string, start int64, dur time.Duration, status model.SpanStatusCode, id byte) model.Span {
	return model.Span{
		TraceID:       testTraceID(id),
		SpanID:        testSpanID(id),
		Name:          name,
		Service:       service,
		Kind:          model.SpanKindServer,
		StartTime:     start,
		EndTime:       start + dur.Nanoseconds(),
		StatusCode:    status,
		StatusMessage: status.String(),
		Labels:        model.NewLabels("env", "prod"),
	}
}

func mustExec(t *testing.T, qe *Engine, query string) *Result {
	t.Helper()
	res, err := qe.Execute(context.Background(), Request{Query: query, Limit: 50})
	if err != nil {
		t.Fatalf("Execute(%q): %v", query, err)
	}
	return res
}

func logBodies(logs []model.LogEntry) []string {
	out := make([]string, len(logs))
	for i, entry := range logs {
		out[i] = entry.Body
	}
	return out
}

func labelValue(row AggregateRow, key string) string {
	v, _ := row.Labels.Get(key)
	return v
}

func aggBy(res *Result, service string) float64 {
	for _, row := range res.Aggregates {
		if labelValue(row, "service") == service {
			return row.Value
		}
	}
	return -1
}
