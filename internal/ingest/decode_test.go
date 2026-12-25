package ingest

import (
	"strings"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func TestDecodeLogBatchDefaultsTimestamp(t *testing.T) {
	t.Parallel()

	now := time.Unix(0, 1_700_000_000_000_000_000)
	body := []byte(`{"logs":[{"severity":"info","service":"checkout","body":"ok","labels":{"env":"prod"}}]}`)
	logs, err := decodeLogs(body, "application/json", 10, now)
	if err != nil {
		t.Fatalf("decodeLogs: %v", err)
	}
	if len(logs) != 1 {
		t.Fatalf("got %d logs", len(logs))
	}
	if logs[0].Timestamp != now.UnixNano() {
		t.Fatalf("timestamp = %d, want %d", logs[0].Timestamp, now.UnixNano())
	}
	if logs[0].Service != "checkout" || logs[0].Body != "ok" {
		t.Fatalf("entry = %+v", logs[0])
	}
	if v, ok := logs[0].Labels.Get("env"); !ok || v != "prod" {
		t.Fatalf("labels = %v", logs[0].Labels)
	}
}

func TestDecodeLogNDJSON(t *testing.T) {
	t.Parallel()

	now := time.Now()
	body := []byte("{\"timestamp\":1700000000000000001,\"severity\":\"warn\",\"service\":\"api\",\"body\":\"one\"}\n{\"severity\":\"error\",\"service\":\"api\",\"body\":\"two\"}\n")
	logs, err := decodeLogs(body, "application/x-ndjson", 10, now)
	if err != nil {
		t.Fatalf("decodeLogs: %v", err)
	}
	if len(logs) != 2 {
		t.Fatalf("got %d logs, want 2", len(logs))
	}
	if logs[0].Severity != model.SeverityWarn || logs[1].Body != "two" {
		t.Fatalf("logs = %+v", logs)
	}
}

func TestDecodeSpanBatchValidatesIDsAndOrder(t *testing.T) {
	t.Parallel()

	now := time.Now()
	valid := []byte(`{"spans":[{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","service":"checkout","name":"pay","kind":"server","start_time":1700000000000000000,"end_time":1700000000000000100,"status":"ok","labels":{"env":"prod"},"events":[{"name":"retry","timestamp":1700000000000000050}]}]}`)
	spans, err := decodeSpans(valid, "application/json", 10, now)
	if err != nil {
		t.Fatalf("decodeSpans: %v", err)
	}
	if len(spans) != 1 || spans[0].Name != "pay" || spans[0].Kind != model.SpanKindServer {
		t.Fatalf("spans = %+v", spans)
	}

	badID := []byte(`{"spans":[{"trace_id":"xyz","span_id":"00f067aa0ba902b7","service":"checkout","name":"pay","start_time":1,"end_time":2}]}`)
	if _, err := decodeSpans(badID, "application/json", 10, now); err == nil {
		t.Fatal("expected invalid trace id")
	}

	inverted := []byte(`{"spans":[{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","service":"checkout","name":"pay","start_time":20,"end_time":10}]}`)
	if _, err := decodeSpans(inverted, "application/json", 10, now); err == nil {
		t.Fatal("expected inverted time range error")
	}
}

func TestDecodeRejectsMalformedAndOversizedBatch(t *testing.T) {
	t.Parallel()

	now := time.Now()
	if _, err := decodeLogs([]byte(`{"logs":`), "application/json", 10, now); err == nil {
		t.Fatal("expected malformed JSON error")
	}
	if _, err := decodeLogs([]byte(`{"items":[]}`), "application/json", 10, now); err == nil {
		t.Fatal("expected missing logs array")
	}
	tooBig := []byte(`{"logs":[{"service":"a","body":"1"},{"service":"a","body":"2"}]}`)
	if _, err := decodeLogs(tooBig, "application/json", 1, now); err == nil || !strings.Contains(err.Error(), "max_batch_size") {
		t.Fatalf("batch limit error = %v", err)
	}
}

func TestParseTimestampRFC3339(t *testing.T) {
	t.Parallel()

	now := time.Now()
	logs, err := decodeLogs([]byte(`{"logs":[{"timestamp":"2023-11-14T22:13:20Z","service":"api","body":"ts"}]}`), "application/json", 10, now)
	if err != nil {
		t.Fatalf("decodeLogs: %v", err)
	}
	want := time.Date(2023, 11, 14, 22, 13, 20, 0, time.UTC).UnixNano()
	if logs[0].Timestamp != want {
		t.Fatalf("timestamp = %d, want %d", logs[0].Timestamp, want)
	}
}
