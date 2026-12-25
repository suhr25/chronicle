package ingest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func TestListenerReceivesAcceptedLogsAndSpans(t *testing.T) {
	t.Parallel()

	ing, _ := startTestIngester(t, Config{FlushInterval: 10 * time.Millisecond})
	listener := &recordingListener{}
	ing.SetListener(listener)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	entry := model.LogEntry{
		Timestamp: time.Now().UnixNano(),
		Severity:  model.SeverityInfo,
		Service:   "api",
		Body:      "accepted",
	}
	if err := ing.SubmitLogs(ctx, []model.LogEntry{entry}, 32); err != nil {
		t.Fatalf("SubmitLogs: %v", err)
	}

	var trace model.TraceID
	trace[15] = 9
	var spanID model.SpanID
	spanID[7] = 3
	span := model.Span{
		TraceID:    trace,
		SpanID:     spanID,
		Name:       "op",
		Service:    "api",
		Kind:       model.SpanKindServer,
		StartTime:  time.Now().UnixNano(),
		EndTime:    time.Now().UnixNano() + 10,
		StatusCode: model.SpanStatusOk,
	}
	if err := ing.SubmitSpans(ctx, []model.Span{span}, 32); err != nil {
		t.Fatalf("SubmitSpans: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		logs, spans := listener.snapshot()
		if len(logs) == 1 && len(spans) == 1 {
			if logs[0].Body != "accepted" || spans[0].Name != "op" {
				t.Fatalf("listener payload logs=%+v spans=%+v", logs, spans)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	logs, spans := listener.snapshot()
	t.Fatalf("listener logs=%d spans=%d", len(logs), len(spans))
}

type recordingListener struct {
	mu    sync.Mutex
	logs  []model.LogEntry
	spans []model.Span
}

func (r *recordingListener) OnLogsAccepted(entries []model.LogEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, entries...)
}

func (r *recordingListener) OnSpansAccepted(spans []model.Span) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.spans = append(r.spans, spans...)
}

func (r *recordingListener) snapshot() ([]model.LogEntry, []model.Span) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]model.LogEntry(nil), r.logs...), append([]model.Span(nil), r.spans...)
}
