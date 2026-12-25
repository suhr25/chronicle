package index

import (
	"bytes"
	"path/filepath"
	"reflect"
	"regexp"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func TestLogIndexRoundTrip(t *testing.T) {
	t.Parallel()

	trace, err := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatal(err)
	}

	b := NewBuilder()
	b.AddLog(1, &model.LogEntry{
		Timestamp: 1,
		Severity:  model.SeverityError,
		Service:   "checkout",
		Body:      "payment retry timeout",
		TraceID:   trace,
		Labels:    model.NewLabels("env", "prod", "zone", "us"),
	})
	b.AddLog(2, &model.LogEntry{
		Timestamp: 2,
		Severity:  model.SeverityInfo,
		Service:   "checkout",
		Body:      "payment accepted",
		Labels:    model.NewLabels("env", "prod", "zone", "eu"),
	})
	b.AddLog(3, &model.LogEntry{
		Timestamp: 3,
		Severity:  model.SeverityWarn,
		Service:   "billing",
		Body:      "invoice retry scheduled",
		Labels:    model.NewLabels("env", "staging", "zone", "us"),
	})

	idx := persistAndOpen(t, b)

	if got, want := idx.LookupLabel("service", "checkout"), []uint32{1, 2}; !reflect.DeepEqual(got, want) {
		t.Fatalf("service=checkout = %v, want %v", got, want)
	}
	if got, want := idx.LookupLabel("severity", "error"), []uint32{1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("severity=error = %v, want %v", got, want)
	}
	if got, want := idx.LookupLabel("trace_id", trace.String()), []uint32{1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("trace_id = %v, want %v", got, want)
	}
	if got, want := idx.LookupLabel("env", "prod"), []uint32{1, 2}; !reflect.DeepEqual(got, want) {
		t.Fatalf("env=prod = %v, want %v", got, want)
	}
	if got, want := idx.LookupLabelValues("zone"), []string{"eu", "us"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("zone values = %v, want %v", got, want)
	}

	re := regexp.MustCompile(`^us|eu$`)
	if got, want := idx.LookupLabelRegex("zone", re), []uint32{1, 2, 3}; !reflect.DeepEqual(got, want) {
		t.Fatalf("zone regex = %v, want %v", got, want)
	}
	if got, want := idx.LookupLabelNotEqual("env", "prod"), []uint32{3}; !reflect.DeepEqual(got, want) {
		t.Fatalf("env!=prod = %v, want %v", got, want)
	}
	if got, want := idx.LookupTokens("payment retry"), []uint32{1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("tokens payment retry = %v, want %v", got, want)
	}
	if got, want := idx.LookupToken("Retry"), []uint32{1, 3}; !reflect.DeepEqual(got, want) {
		t.Fatalf("token Retry = %v, want %v", got, want)
	}

	got := idx.Match([]LabelMatcher{
		{Type: MatchEqual, Key: "service", Value: "checkout"},
		{Type: MatchNotEqual, Key: "zone", Value: "eu"},
		{Type: MatchRegex, Key: "severity", Value: "error|warn"},
	}, []string{"timeout"})
	if want := []uint32{1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("combined match = %v, want %v", got, want)
	}

	got = idx.Match([]LabelMatcher{
		{Type: MatchNotRegex, Key: "service", Value: "bill.*"},
	}, nil)
	if want := []uint32{1, 2}; !reflect.DeepEqual(got, want) {
		t.Fatalf("not regex match = %v, want %v", got, want)
	}

	stats := idx.Stats()
	if stats.DocCount != 3 {
		t.Fatalf("doc count = %d", stats.DocCount)
	}
	if stats.LabelKeyCount == 0 || stats.LabelPairCount == 0 || stats.TokenCount == 0 || stats.TotalPostings == 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestSpanIndexRoundTrip(t *testing.T) {
	t.Parallel()

	traceA, err := model.ParseTraceID("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	traceB, err := model.ParseTraceID("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	if err != nil {
		t.Fatal(err)
	}
	spanA, err := model.ParseSpanID("00f067aa0ba902b7")
	if err != nil {
		t.Fatal(err)
	}
	spanB, err := model.ParseSpanID("10f067aa0ba902b7")
	if err != nil {
		t.Fatal(err)
	}

	b := NewBuilder()
	b.AddSpan(10, &model.Span{
		TraceID:       traceA,
		SpanID:        spanA,
		Name:          "POST /checkout",
		Service:       "checkout",
		Kind:          model.SpanKindServer,
		StartTime:     1,
		EndTime:       2,
		StatusCode:    model.SpanStatusError,
		StatusMessage: "upstream timeout",
		Labels:        model.NewLabels("env", "prod"),
		Attributes:    map[string]string{"http.status": "504"},
	})
	b.AddSpan(11, &model.Span{
		TraceID:       traceB,
		SpanID:        spanB,
		Name:          "GET /healthz",
		Service:       "checkout",
		Kind:          model.SpanKindInternal,
		StartTime:     1,
		EndTime:       2,
		StatusCode:    model.SpanStatusOk,
		StatusMessage: "ok",
		Labels:        model.NewLabels("env", "prod"),
		Attributes:    map[string]string{"http.status": "200"},
	})

	idx := persistAndOpen(t, b)

	if got, want := idx.LookupLabel("operation", "POST /checkout"), []uint32{10}; !reflect.DeepEqual(got, want) {
		t.Fatalf("operation = %v, want %v", got, want)
	}
	if got, want := idx.LookupLabel("status", "error"), []uint32{10}; !reflect.DeepEqual(got, want) {
		t.Fatalf("status = %v, want %v", got, want)
	}
	if got, want := idx.LookupLabel("kind", "server"), []uint32{10}; !reflect.DeepEqual(got, want) {
		t.Fatalf("kind = %v, want %v", got, want)
	}
	if got, want := idx.LookupLabel("http.status", "504"), []uint32{10}; !reflect.DeepEqual(got, want) {
		t.Fatalf("attribute = %v, want %v", got, want)
	}
	if got, want := idx.LookupLabel("trace_id", traceA.String()), []uint32{10}; !reflect.DeepEqual(got, want) {
		t.Fatalf("trace_id = %v, want %v", got, want)
	}
	if got, want := idx.LookupTokens("checkout timeout"), []uint32{10}; !reflect.DeepEqual(got, want) {
		t.Fatalf("span tokens = %v, want %v", got, want)
	}

	got := idx.Match([]LabelMatcher{
		{Type: MatchEqual, Key: "service", Value: "checkout"},
		{Type: MatchRegex, Key: "http.status", Value: "5.."},
	}, []string{"timeout"})
	if want := []uint32{10}; !reflect.DeepEqual(got, want) {
		t.Fatalf("span match = %v, want %v", got, want)
	}
}

func TestMemIndexQueriesWithoutPersist(t *testing.T) {
	t.Parallel()

	b := NewBuilder()
	b.AddLog(7, &model.LogEntry{
		Timestamp: 1,
		Severity:  model.SeverityInfo,
		Service:   "api",
		Body:      "ready",
		Labels:    model.NewLabels("env", "dev"),
	})
	mem := b.Build()
	if got, want := mem.LookupLabel("service", "api"), []uint32{7}; !reflect.DeepEqual(got, want) {
		t.Fatalf("mem lookup = %v, want %v", got, want)
	}
	if got := mem.Match(nil, nil); !reflect.DeepEqual(got, []uint32{7}) {
		t.Fatalf("empty match = %v", got)
	}
}

func TestBuilderWriteToReadFrom(t *testing.T) {
	t.Parallel()

	b := NewBuilder()
	b.AddLog(1, &model.LogEntry{
		Timestamp: 1,
		Severity:  model.SeverityDebug,
		Service:   "worker",
		Body:      "tick",
	})
	var buf bytes.Buffer
	if _, err := b.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	idx, err := ReadFrom(&buf)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if got, want := idx.LookupLabel("service", "worker"), []uint32{1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip lookup = %v, want %v", got, want)
	}
}

func persistAndOpen(t *testing.T, b *Builder) *Index {
	t.Helper()
	path := filepath.Join(t.TempDir(), "logs.idx")
	if err := b.WriteFile(path); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	idx, err := OpenFile(path)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	return idx
}
