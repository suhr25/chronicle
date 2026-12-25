package query

import (
	"testing"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/model"
)

func TestMatchLogBooleanRegexAndText(t *testing.T) {
	t.Parallel()

	entry := model.LogEntry{
		Timestamp: 1,
		Severity:  model.SeverityError,
		Service:   "api",
		Body:      "request timeout while calling payments",
		TraceID:   testTraceID(1),
		SpanID:    testSpanID(1),
		Labels:    model.NewLabels("env", "prod", "path", "/v1/checkout", "http.status_code", "504"),
	}

	cases := []struct {
		query string
		want  bool
	}{
		{`service="api" and env="prod"`, true},
		{`service="api" severity>=error`, true},
		{`service="web" or env="prod"`, true},
		{`not service="web"`, true},
		{`(service="web" or service="api") and path=~"/v1/.*"`, true},
		{`path=~"/v2/.*"`, false},
		{`env!="dev"`, true},
		{`host!~"test-.*"`, true},
		{`~"timeout"`, true},
		{`~"TIMEOUT"`, true},
		{`!"healthcheck"`, true},
		{`~"healthcheck"`, false},
		{`has(trace_id)`, true},
		{`has(http.status_code)`, true},
		{`has(missing)`, false},
		{`http.status_code>=500`, true},
		{`severity="error"`, true},
		{`not (service="api" and env="prod")`, false},
	}
	for _, tc := range cases {
		q := mustParse(t, tc.query)
		if got := MatchLog(&entry, q.Filter); got != tc.want {
			t.Fatalf("MatchLog(%q) = %v, want %v", tc.query, got, tc.want)
		}
	}
}

func TestMatchSpanFieldsAndDuration(t *testing.T) {
	t.Parallel()

	span := model.Span{
		TraceID:       testTraceID(2),
		SpanID:        testSpanID(2),
		ParentSpanID:  testSpanID(1),
		Name:          "GET /v1/pay",
		Service:       "checkout",
		Kind:          model.SpanKindServer,
		StartTime:     100,
		EndTime:       100 + 250_000_000,
		StatusCode:    model.SpanStatusError,
		StatusMessage: "deadline exceeded",
		Labels:        model.NewLabels("env", "prod", "http.status_code", "500"),
	}

	cases := []struct {
		query string
		want  bool
	}{
		{`spans name=~"GET /v1/.*"`, true},
		{`service="checkout" status=error`, true},
		{`kind=server duration>200ms`, true},
		{`duration<200ms`, false},
		{`status>=error`, true},
		{`has(parent_span_id)`, true},
		{`~"deadline"`, true},
		{`http.status_code="500"`, true},
		{`not status=ok`, true},
	}
	for _, tc := range cases {
		q := mustParse(t, tc.query)
		if got := MatchSpan(&span, q.Filter); got != tc.want {
			t.Fatalf("MatchSpan(%q) = %v, want %v", tc.query, got, tc.want)
		}
	}
}

func mustParse(t *testing.T, input string) *cql.Query {
	t.Helper()
	q, err := cql.Parse(input)
	if err != nil {
		t.Fatalf("Parse(%q): %v", input, err)
	}
	return q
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
