package tail

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func TestBrokerFanOutAndFilter(t *testing.T) {
	t.Parallel()

	broker := NewBroker(Options{BufferSize: 8})
	t.Cleanup(broker.Close)

	all := mustSubscribe(t, broker, "", TargetAll)
	errorsOnly := mustSubscribe(t, broker, `service="api" severity>=error`, TargetLogs)
	spansOnly := mustSubscribe(t, broker, `status=error`, TargetSpans)

	broker.PublishLogs([]model.LogEntry{
		testLog("api", "timeout", model.SeverityError),
		testLog("web", "ok", model.SeverityInfo),
	})
	broker.PublishSpans([]model.Span{
		testSpan("checkout", "charge", model.SpanStatusError),
		testSpan("checkout", "health", model.SpanStatusOk),
	})

	gotAll := drainEvents(t, all, 4)
	if len(gotAll) != 4 {
		t.Fatalf("all subscriber events = %d, want 4", len(gotAll))
	}
	gotErrors := drainEvents(t, errorsOnly, 1)
	if len(gotErrors) != 1 || gotErrors[0].Log.Body != "timeout" {
		t.Fatalf("filtered logs = %+v", gotErrors)
	}
	gotSpans := drainEvents(t, spansOnly, 1)
	if len(gotSpans) != 1 || gotSpans[0].Span.Name != "charge" {
		t.Fatalf("filtered spans = %+v", gotSpans)
	}

	stats := broker.Stats()
	if stats.Subscribers != 3 {
		t.Fatalf("subscribers = %d, want 3", stats.Subscribers)
	}
	if stats.Published != 4 {
		t.Fatalf("published = %d, want 4", stats.Published)
	}
	if stats.Delivered != 6 {
		t.Fatalf("delivered = %d, want 6", stats.Delivered)
	}
}

func TestBrokerSlowConsumerDropsWithoutBlocking(t *testing.T) {
	t.Parallel()

	broker := NewBroker(Options{BufferSize: 1})
	t.Cleanup(broker.Close)

	slow := mustSubscribe(t, broker, "", TargetLogs)
	fast := mustSubscribe(t, broker, "", TargetLogs)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 8; i++ {
			broker.PublishLogs([]model.LogEntry{testLog("api", "burst", model.SeverityInfo)})
		}
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Publish blocked on a slow consumer")
	}

	if slow.Dropped() != 7 {
		t.Fatalf("slow dropped = %d, want 7", slow.Dropped())
	}
	if fast.Dropped() != 7 {
		t.Fatalf("unread fast dropped = %d, want 7", fast.Dropped())
	}
	stats := broker.Stats()
	if stats.Dropped != 14 {
		t.Fatalf("global dropped = %d, want 14", stats.Dropped)
	}
	if stats.Delivered != 2 {
		t.Fatalf("delivered = %d, want 2", stats.Delivered)
	}
	if stats.Published != 8 {
		t.Fatalf("published = %d, want 8", stats.Published)
	}
}

func TestBrokerUnsubscribeAndClose(t *testing.T) {
	t.Parallel()

	broker := NewBroker(Options{BufferSize: 4})
	sub := mustSubscribe(t, broker, "", TargetLogs)
	broker.Unsubscribe(sub)
	broker.Unsubscribe(sub)

	select {
	case _, open := <-sub.C():
		if open {
			t.Fatal("expected closed channel after unsubscribe")
		}
	case <-time.After(time.Second):
		t.Fatal("unsubscribe did not close channel")
	}
	if broker.Stats().Subscribers != 0 {
		t.Fatalf("subscribers = %d, want 0", broker.Stats().Subscribers)
	}

	live := mustSubscribe(t, broker, "", TargetAll)
	broker.Close()
	broker.Close()
	select {
	case _, open := <-live.C():
		if open {
			t.Fatal("expected closed channel after broker close")
		}
	case <-time.After(time.Second):
		t.Fatal("close did not drain subscriber")
	}
	if _, err := broker.Subscribe(Filter{Target: TargetLogs}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Subscribe after close = %v, want ErrClosed", err)
	}
}

func TestBrokerConcurrentPublishRace(t *testing.T) {
	t.Parallel()

	broker := NewBroker(Options{BufferSize: 32})
	t.Cleanup(broker.Close)

	const subscribers = 8
	subs := make([]*Subscriber, subscribers)
	for i := 0; i < subscribers; i++ {
		target := TargetAll
		if i%2 == 0 {
			target = TargetLogs
		}
		subs[i] = mustSubscribe(t, broker, `service="api"`, target)
	}

	var received atomic.Uint64
	var wg sync.WaitGroup
	for _, sub := range subs {
		wg.Add(1)
		go func(sub *Subscriber) {
			defer wg.Done()
			for range sub.C() {
				received.Add(1)
			}
		}(sub)
	}

	var publishers sync.WaitGroup
	for i := 0; i < 8; i++ {
		publishers.Add(1)
		go func() {
			defer publishers.Done()
			for j := 0; j < 50; j++ {
				broker.PublishLogs([]model.LogEntry{testLog("api", "race", model.SeverityInfo)})
				broker.PublishSpans([]model.Span{testSpan("api", "op", model.SpanStatusOk)})
			}
		}()
	}
	publishers.Wait()
	broker.Close()
	wg.Wait()

	stats := broker.Stats()
	if stats.Published != 800 {
		t.Fatalf("published = %d, want 800", stats.Published)
	}
	if stats.Delivered+stats.Dropped == 0 {
		t.Fatal("expected deliveries or drops under concurrency")
	}
	if received.Load() != stats.Delivered {
		t.Fatalf("received = %d, delivered = %d", received.Load(), stats.Delivered)
	}
}

func TestCompileFilterRejectsPipelineAndMismatch(t *testing.T) {
	t.Parallel()

	if _, err := CompileFilter(`logs | count by (service)`, TargetLogs); err == nil {
		t.Fatal("expected pipeline rejection")
	}
	if _, err := CompileFilter(`spans status=error`, TargetLogs); err == nil {
		t.Fatal("expected target mismatch")
	}
	if _, err := CompileFilter(`service=`, TargetLogs); err == nil {
		t.Fatal("expected parse error")
	}
	if _, err := ParseTarget("metrics"); err == nil {
		t.Fatal("expected invalid target")
	}

	filter, err := CompileFilter(`logs service="api"`, TargetAll)
	if err != nil {
		t.Fatalf("CompileFilter: %v", err)
	}
	if !filter.matchLog(ptrLog(testLog("api", "ok", model.SeverityInfo))) {
		t.Fatal("expected log match")
	}
	if filter.matchSpan(ptrSpan(testSpan("api", "op", model.SpanStatusOk))) {
		t.Fatal("CQL logs target should exclude spans")
	}
}

func mustSubscribe(t *testing.T, broker *Broker, query string, target Target) *Subscriber {
	t.Helper()
	filter, err := CompileFilter(query, target)
	if err != nil {
		t.Fatalf("CompileFilter: %v", err)
	}
	sub, err := broker.Subscribe(filter)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	return sub
}

func drainEvents(t *testing.T, sub *Subscriber, n int) []Event {
	t.Helper()
	out := make([]Event, 0, n)
	deadline := time.After(2 * time.Second)
	for len(out) < n {
		select {
		case event, open := <-sub.C():
			if !open {
				return out
			}
			out = append(out, event)
		case <-deadline:
			return out
		}
	}
	return out
}

func testLog(service, body string, sev model.Severity) model.LogEntry {
	return model.LogEntry{
		Timestamp: time.Now().UnixNano(),
		Severity:  sev,
		Service:   service,
		Body:      body,
		Labels:    model.NewLabels("env", "prod"),
	}
}

func testSpan(service, name string, status model.SpanStatusCode) model.Span {
	now := time.Now().UnixNano()
	var trace model.TraceID
	trace[15] = 1
	var spanID model.SpanID
	spanID[7] = 2
	return model.Span{
		TraceID:    trace,
		SpanID:     spanID,
		Name:       name,
		Service:    service,
		Kind:       model.SpanKindServer,
		StartTime:  now,
		EndTime:    now + int64(20*time.Millisecond),
		StatusCode: status,
		Labels:     model.NewLabels("env", "prod"),
	}
}

func ptrLog(entry model.LogEntry) *model.LogEntry { return &entry }
func ptrSpan(span model.Span) *model.Span         { return &span }
