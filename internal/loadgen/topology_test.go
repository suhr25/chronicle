package loadgen

import (
	"math/rand"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func TestGenerateTraceCorrelationAndHierarchy(t *testing.T) {
	t.Parallel()

	cfg := Default()
	cfg.Seed = 42
	cfg.ErrorRate = 0
	cfg.BatchSize = 1
	rng := rand.New(rand.NewSource(cfg.Seed))
	now := time.Unix(1_700_000_000, 0).UTC()

	batch, err := GenerateBatch(rng, cfg, now)
	if err != nil {
		t.Fatalf("GenerateBatch: %v", err)
	}
	if len(batch.Traces) != 1 {
		t.Fatalf("traces = %d, want 1", len(batch.Traces))
	}
	if batch.Traces[0].IsZero() {
		t.Fatal("trace id is zero")
	}
	if len(batch.Spans) < 10 {
		t.Fatalf("spans = %d, want a multi-span tree", len(batch.Spans))
	}
	if len(batch.Logs) != len(batch.Spans)*2 {
		t.Fatalf("logs = %d, want %d", len(batch.Logs), len(batch.Spans)*2)
	}

	byID := make(map[model.SpanID]model.Span, len(batch.Spans))
	roots := 0
	services := map[string]struct{}{}
	for _, span := range batch.Spans {
		if err := span.Validate(); err != nil {
			t.Fatalf("span validate: %v", err)
		}
		if span.TraceID != batch.Traces[0] {
			t.Fatalf("span trace %s != %s", span.TraceID, batch.Traces[0])
		}
		if span.SpanID.IsZero() {
			t.Fatal("zero span id")
		}
		if _, exists := byID[span.SpanID]; exists {
			t.Fatalf("duplicate span id %s", span.SpanID)
		}
		byID[span.SpanID] = span
		services[span.Service] = struct{}{}
		if span.IsRoot() {
			roots++
		}
	}
	if roots != 1 {
		t.Fatalf("roots = %d, want 1", roots)
	}
	for _, span := range batch.Spans {
		if span.IsRoot() {
			continue
		}
		parent, ok := byID[span.ParentSpanID]
		if !ok {
			t.Fatalf("missing parent %s for %s", span.ParentSpanID, span.SpanID)
		}
		if parent.TraceID != span.TraceID {
			t.Fatalf("parent trace mismatch")
		}
		if span.StartTime < parent.StartTime || span.EndTime > parent.EndTime {
			t.Fatalf("span %s is not nested in parent %s", span.Name, parent.Name)
		}
	}

	wantServices := []string{
		serviceGateway, serviceAuth, serviceOrder, servicePayment,
		serviceInventory, servicePostgres, serviceNotification,
	}
	for _, name := range wantServices {
		if _, ok := services[name]; !ok {
			t.Fatalf("missing service %s", name)
		}
	}

	for _, entry := range batch.Logs {
		if err := entry.Validate(); err != nil {
			t.Fatalf("log validate: %v", err)
		}
		if entry.TraceID != batch.Traces[0] {
			t.Fatalf("log trace %s != %s", entry.TraceID, batch.Traces[0])
		}
		span, ok := byID[entry.SpanID]
		if !ok {
			t.Fatalf("log span %s not in trace", entry.SpanID)
		}
		if entry.Service != span.Service {
			t.Fatalf("log service %s != span service %s", entry.Service, span.Service)
		}
		if _, ok := entry.Labels.Get("request_id"); !ok {
			t.Fatal("log missing request_id")
		}
		if _, ok := entry.Labels.Get("latency_ms"); !ok {
			t.Fatal("log missing latency_ms")
		}
		if _, ok := entry.Labels.Get("route"); !ok {
			t.Fatal("log missing route")
		}
		if _, ok := entry.Labels.Get("status_code"); !ok {
			t.Fatal("log missing status_code")
		}
		if env, _ := entry.Labels.Get("env"); env != "prod" {
			t.Fatalf("env = %q", env)
		}
	}
}

func TestGenerateDeterministicSeed(t *testing.T) {
	t.Parallel()

	cfg := Default()
	cfg.Seed = 7
	cfg.BatchSize = 2
	cfg.ErrorRate = 0.25
	now := time.Unix(1_700_000_100, 0).UTC()

	first, err := GenerateBatch(rand.New(rand.NewSource(cfg.Seed)), cfg, now)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	second, err := GenerateBatch(rand.New(rand.NewSource(cfg.Seed)), cfg, now)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if first.Traces[0] != second.Traces[0] || first.Spans[0].SpanID != second.Spans[0].SpanID {
		t.Fatal("seeded generation was not deterministic")
	}
}

func TestErrorRateBounds(t *testing.T) {
	t.Parallel()

	cfg := Default()
	cfg.BatchSize = 1
	cfg.ErrorRate = 0.2
	rng := rand.New(rand.NewSource(99))
	now := time.Unix(1_700_000_200, 0).UTC()

	const n = 400
	failed := 0
	for i := 0; i < n; i++ {
		batch, err := GenerateBatch(rng, cfg, now)
		if err != nil {
			t.Fatalf("GenerateBatch: %v", err)
		}
		rootFailed := false
		for _, span := range batch.Spans {
			if span.IsRoot() && span.StatusCode == model.SpanStatusError {
				rootFailed = true
			}
		}
		if rootFailed {
			failed++
		}
	}
	rate := float64(failed) / float64(n)
	if rate < 0.10 || rate > 0.32 {
		t.Fatalf("error rate = %.3f, want near 0.20", rate)
	}
}

func TestErrorRateZeroProducesNoRootErrors(t *testing.T) {
	t.Parallel()

	cfg := Default()
	cfg.BatchSize = 4
	cfg.ErrorRate = 0
	batch, err := GenerateBatch(rand.New(rand.NewSource(3)), cfg, time.Now())
	if err != nil {
		t.Fatalf("GenerateBatch: %v", err)
	}
	for _, span := range batch.Spans {
		if span.StatusCode == model.SpanStatusError {
			t.Fatalf("unexpected error span %s", span.Name)
		}
	}
}
