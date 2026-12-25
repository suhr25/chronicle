package cql

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func TestParseEmptyAndTarget(t *testing.T) {
	t.Parallel()

	q, err := Parse("")
	if err != nil {
		t.Fatal(err)
	}
	if q.Target != TargetAuto || q.Filter != nil || len(q.Pipeline) != 0 {
		t.Fatalf("empty query = %+v", q)
	}

	q, err = Parse("LOGS")
	if err != nil {
		t.Fatal(err)
	}
	if q.Target != TargetLogs {
		t.Fatalf("target = %v", q.Target)
	}

	q, err = Parse(`spans duration>200ms`)
	if err != nil {
		t.Fatal(err)
	}
	if q.Target != TargetSpans {
		t.Fatalf("target = %v", q.Target)
	}
	cmp, ok := q.Filter.(*CompareExpr)
	if !ok {
		t.Fatalf("filter type %T", q.Filter)
	}
	if cmp.Field != "duration" || cmp.Op != CmpGt || cmp.Value.Duration != 200*time.Millisecond {
		t.Fatalf("compare = %+v", cmp)
	}
}

func TestParseLabelMatchers(t *testing.T) {
	t.Parallel()

	q := mustParse(t, `service="api" env!="dev" host=~"web-.*" zone!~"test"`)
	and := mustBinary(t, q.Filter, OpAnd)
	_ = and

	q = mustParse(t, `http.status_code="500" k8s.pod.name="checkout-0"`)
	left := mustLabel(t, mustBinary(t, q.Filter, OpAnd).Left)
	if left.Key != "http.status_code" || left.Value != "500" || left.Op != MatchEqual {
		t.Fatalf("left matcher = %+v", left)
	}
}

func TestParseImplicitAndAndPrecedence(t *testing.T) {
	t.Parallel()

	q := mustParse(t, `service="api" severity>=error ~"timeout"`)
	root := mustBinary(t, q.Filter, OpAnd)
	inner := mustBinary(t, root.Left, OpAnd)
	if _, ok := inner.Left.(*LabelMatcher); !ok {
		t.Fatalf("left = %T", inner.Left)
	}
	if _, ok := inner.Right.(*CompareExpr); !ok {
		t.Fatalf("mid = %T", inner.Right)
	}
	if _, ok := root.Right.(*TextExpr); !ok {
		t.Fatalf("right = %T", root.Right)
	}

	q = mustParse(t, `a="1" or b="2" and c="3"`)
	or := mustBinary(t, q.Filter, OpOr)
	mustBinary(t, or.Right, OpAnd)

	q = mustParse(t, `not a="1" and b="2"`)
	and := mustBinary(t, q.Filter, OpAnd)
	if _, ok := and.Left.(*NotExpr); !ok {
		t.Fatalf("not precedence: left = %T", and.Left)
	}

	q = mustParse(t, `(a="1" or b="2") c="3"`)
	and = mustBinary(t, q.Filter, OpAnd)
	mustBinary(t, and.Left, OpOr)
}

func TestParseCompareSeverityDurationStatus(t *testing.T) {
	t.Parallel()

	q := mustParse(t, `severity >= error`)
	cmp := mustCompare(t, q.Filter)
	if cmp.Value.Kind != ValueSeverity || cmp.Value.Severity != model.SeverityError {
		t.Fatalf("severity compare = %+v", cmp.Value)
	}

	q = mustParse(t, `severity>="WARNING"`)
	cmp = mustCompare(t, q.Filter)
	if cmp.Value.Severity != model.SeverityWarn {
		t.Fatalf("warning alias = %+v", cmp.Value)
	}

	q = mustParse(t, `duration > 200ms`)
	cmp = mustCompare(t, q.Filter)
	if cmp.Value.Kind != ValueDuration || cmp.Value.Duration != 200*time.Millisecond {
		t.Fatalf("duration compare = %+v", cmp.Value)
	}

	q = mustParse(t, `http.status_code >= 500`)
	cmp = mustCompare(t, q.Filter)
	if cmp.Value.Kind != ValueInt || cmp.Value.Int != 500 {
		t.Fatalf("status code compare = %+v", cmp.Value)
	}

	q = mustParse(t, `latency < 1.5`)
	cmp = mustCompare(t, q.Filter)
	if cmp.Value.Kind != ValueFloat || cmp.Value.Float != 1.5 {
		t.Fatalf("float compare = %+v", cmp.Value)
	}

	q = mustParse(t, `status >= error`)
	cmp = mustCompare(t, q.Filter)
	if cmp.Value.Kind != ValueStatus || cmp.Value.Status != model.SpanStatusError {
		t.Fatalf("span status compare = %+v", cmp.Value)
	}

	q = mustParse(t, `service="api" | sort duration desc`)
	if q.Target != TargetAuto {
		t.Fatalf("target = %v", q.Target)
	}
}

func TestParseTextAndExists(t *testing.T) {
	t.Parallel()

	q := mustParse(t, `~"connection timeout"`)
	text := mustText(t, q.Filter)
	if text.Pattern != "connection timeout" || text.Negated {
		t.Fatalf("text = %+v", text)
	}

	q = mustParse(t, `"timeout"`)
	text = mustText(t, q.Filter)
	if text.Pattern != "timeout" {
		t.Fatalf("bare string = %+v", text)
	}

	q = mustParse(t, `!"healthcheck"`)
	text = mustText(t, q.Filter)
	if !text.Negated || text.Pattern != "healthcheck" {
		t.Fatalf("negated text = %+v", text)
	}

	q = mustParse(t, `has(trace_id)`)
	exists := mustExists(t, q.Filter)
	if exists.Field != "trace_id" {
		t.Fatalf("exists = %+v", exists)
	}

	q = mustParse(t, `trace_id != ""`)
	exists = mustExists(t, q.Filter)
	if exists.Field != "trace_id" {
		t.Fatalf("empty inequality exists = %+v", exists)
	}
}

func TestParsePipelineStages(t *testing.T) {
	t.Parallel()

	q := mustParse(t, `service="api" | count by (service, status) | sort desc | limit 10`)
	if len(q.Pipeline) != 3 {
		t.Fatalf("pipeline len = %d", len(q.Pipeline))
	}
	agg := mustAgg(t, q.Pipeline[0])
	if agg.Func != AggCount || len(agg.By) != 2 || agg.By[0] != "service" || agg.By[1] != "status" {
		t.Fatalf("count stage = %+v", agg)
	}
	sortStage := mustSort(t, q.Pipeline[1])
	if !sortStage.Desc || sortStage.Field != "" {
		t.Fatalf("sort stage = %+v", sortStage)
	}
	limit := mustLimit(t, q.Pipeline[2])
	if limit.N != 10 {
		t.Fatalf("limit = %+v", limit)
	}

	q = mustParse(t, `| rate(5m) by (service) | avg(duration) | min(bytes) | max(bytes) | sum(bytes) | p50(duration) | p90(duration) | p95(duration) | p99(duration)`)
	if len(q.Pipeline) != 9 {
		t.Fatalf("pipeline len = %d", len(q.Pipeline))
	}
	rate := mustAgg(t, q.Pipeline[0])
	if rate.Func != AggRate || rate.Window != 5*time.Minute || len(rate.By) != 1 {
		t.Fatalf("rate = %+v", rate)
	}
	if mustAgg(t, q.Pipeline[1]).Func != AggAvg {
		t.Fatalf("avg = %+v", q.Pipeline[1])
	}
	if mustAgg(t, q.Pipeline[8]).Func != AggP99 {
		t.Fatalf("p99 = %+v", q.Pipeline[8])
	}

	q = mustParse(t, `| top 5 by (service) | sort duration asc`)
	top := mustTop(t, q.Pipeline[0])
	if top.N != 5 || top.By != "service" {
		t.Fatalf("top = %+v", top)
	}
	sortStage = mustSort(t, q.Pipeline[1])
	if sortStage.Field != "duration" || sortStage.Desc {
		t.Fatalf("sort = %+v", sortStage)
	}
}

func TestParseRegexCompiled(t *testing.T) {
	t.Parallel()

	q := mustParse(t, `host=~"api-[0-9]+"`)
	m := mustLabel(t, q.Filter)
	if m.Regex == nil || !m.Regex.MatchString("api-12") {
		t.Fatalf("regex not compiled: %+v", m)
	}
}

func TestParseRoundTrip(t *testing.T) {
	t.Parallel()

	queries := []string{
		`logs service="api" and severity>=error and ~"timeout"`,
		`spans duration>200ms`,
		`(service="api" or service="web") and not ~"healthcheck"`,
		`http.status_code>=500 | count by (service) | sort desc | limit 20`,
		`| rate(5m) by (service, env) | top 3 by (service)`,
		`has(trace_id) severity>="warn"`,
		`k8s.pod.name=~"checkout-.*" | p99(duration) by (service)`,
		`!"healthcheck" | limit 5`,
	}
	for _, input := range queries {
		q := mustParse(t, input)
		formatted := q.String()
		again, err := Parse(formatted)
		if err != nil {
			t.Fatalf("Parse(%q) round-trip of %q: %v", formatted, input, err)
		}
		if again.String() != formatted {
			t.Fatalf("round-trip format mismatch:\n got %q\nwant %q", again.String(), formatted)
		}
	}
}

func TestParseValidationErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		input   string
		contain string
		line    int
		column  int
	}{
		{`host=~"["`, "invalid regex", 1, 7},
		{`severity>=notice`, "invalid severity", 1, 11},
		{`status=canceled`, "invalid span status", 1, 8},
		{`| limit 0`, "limit must be positive", 1, 9},
		{`| limit -1`, "unexpected", 1, 9},
		{`| rate(0s)`, "rate window must be positive", 1, 8},
		{`duration > 5`, "expected duration", 1, 12},
		{`| top 0 by (service)`, "top count must be positive", 1, 7},
		{`service="api" AND`, "unexpected token", 1, 18},
		{`(service="api"`, "expected ')'", 1, 15},
		{`service="api" | foo`, "unexpected pipeline stage", 1, 17},
	}
	for _, tc := range cases {
		_, err := Parse(tc.input)
		if err == nil {
			t.Fatalf("Parse(%q) succeeded, want error", tc.input)
		}
		var pe *ParseError
		if !errors.As(err, &pe) {
			t.Fatalf("Parse(%q) error type %T: %v", tc.input, err, err)
		}
		if !strings.Contains(pe.Message, tc.contain) && !strings.Contains(pe.Error(), tc.contain) {
			t.Fatalf("Parse(%q) message %q, want substring %q", tc.input, pe.Message, tc.contain)
		}
		if pe.Line != tc.line || pe.Column != tc.column {
			t.Fatalf("Parse(%q) pos = %d:%d, want %d:%d (%v)", tc.input, pe.Line, pe.Column, tc.line, tc.column, pe)
		}
		if pe.Offset < 0 {
			t.Fatalf("negative offset for %q", tc.input)
		}
		diag := pe.Error()
		if !strings.Contains(diag, "^") {
			t.Fatalf("missing caret in %q", diag)
		}
	}
}

func TestParseErrorOffset(t *testing.T) {
	t.Parallel()

	_, err := Parse("service=\"api\"\n@")
	if err == nil {
		t.Fatal("expected error")
	}
	var pe *ParseError
	if !errors.As(err, &pe) {
		t.Fatalf("type %T", err)
	}
	if pe.Line != 2 || pe.Column != 1 || pe.Offset != 14 {
		t.Fatalf("pos = %+v", pe)
	}
	if pe.Token != "@" {
		t.Fatalf("token = %q", pe.Token)
	}
}

func TestDurationParseAndFormat(t *testing.T) {
	t.Parallel()

	cases := map[string]time.Duration{
		"500us": 500 * time.Microsecond,
		"200ms": 200 * time.Millisecond,
		"5s":    5 * time.Second,
		"15m":   15 * time.Minute,
		"1h":    time.Hour,
		"7d":    7 * 24 * time.Hour,
	}
	for lit, want := range cases {
		got, err := ParseDuration(lit)
		if err != nil {
			t.Fatalf("ParseDuration(%q): %v", lit, err)
		}
		if got != want {
			t.Fatalf("ParseDuration(%q) = %v, want %v", lit, got, want)
		}
		if formatDuration(got) != lit {
			t.Fatalf("formatDuration(%v) = %q, want %q", got, formatDuration(got), lit)
		}
	}
	if _, err := ParseDuration("5"); err == nil {
		t.Fatal("expected error for unitless duration")
	}
}

func mustParse(t *testing.T, input string) *Query {
	t.Helper()
	q, err := Parse(input)
	if err != nil {
		t.Fatalf("Parse(%q): %v", input, err)
	}
	return q
}

func mustBinary(t *testing.T, expr Expr, op BinaryOp) *BinaryExpr {
	t.Helper()
	bin, ok := expr.(*BinaryExpr)
	if !ok {
		t.Fatalf("expr %T, want BinaryExpr", expr)
	}
	if bin.Op != op {
		t.Fatalf("op = %s, want %s", bin.Op, op)
	}
	return bin
}

func mustLabel(t *testing.T, expr Expr) *LabelMatcher {
	t.Helper()
	m, ok := expr.(*LabelMatcher)
	if !ok {
		t.Fatalf("expr %T, want LabelMatcher", expr)
	}
	return m
}

func mustCompare(t *testing.T, expr Expr) *CompareExpr {
	t.Helper()
	cmp, ok := expr.(*CompareExpr)
	if !ok {
		t.Fatalf("expr %T, want CompareExpr", expr)
	}
	return cmp
}

func mustText(t *testing.T, expr Expr) *TextExpr {
	t.Helper()
	text, ok := expr.(*TextExpr)
	if !ok {
		t.Fatalf("expr %T, want TextExpr", expr)
	}
	return text
}

func mustExists(t *testing.T, expr Expr) *ExistsExpr {
	t.Helper()
	exists, ok := expr.(*ExistsExpr)
	if !ok {
		t.Fatalf("expr %T, want ExistsExpr", expr)
	}
	return exists
}

func mustAgg(t *testing.T, stage Stage) *AggregateStage {
	t.Helper()
	agg, ok := stage.(*AggregateStage)
	if !ok {
		t.Fatalf("stage %T, want AggregateStage", stage)
	}
	return agg
}

func mustSort(t *testing.T, stage Stage) *SortStage {
	t.Helper()
	sortStage, ok := stage.(*SortStage)
	if !ok {
		t.Fatalf("stage %T, want SortStage", stage)
	}
	return sortStage
}

func mustLimit(t *testing.T, stage Stage) *LimitStage {
	t.Helper()
	limit, ok := stage.(*LimitStage)
	if !ok {
		t.Fatalf("stage %T, want LimitStage", stage)
	}
	return limit
}

func mustTop(t *testing.T, stage Stage) *TopStage {
	t.Helper()
	top, ok := stage.(*TopStage)
	if !ok {
		t.Fatalf("stage %T, want TopStage", stage)
	}
	return top
}
