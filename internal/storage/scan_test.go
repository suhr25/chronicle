package storage

import (
	"context"
	"testing"

	"github.com/suhr25/chronicle/internal/index"
	"github.com/suhr25/chronicle/internal/model"
)

func TestScanLogsPrunesBlocksAndUsesIndex(t *testing.T) {
	t.Parallel()

	eng := openTestEngine(t, testConfig(t))
	ctx := context.Background()

	early := sampleLog("early", 1_700_000_000_000_000_100, model.SeverityInfo)
	early.Service = "api"
	if err := eng.AppendLog(ctx, early); err != nil {
		t.Fatalf("AppendLog early: %v", err)
	}
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("Flush early: %v", err)
	}

	late := sampleLog("late timeout", 1_700_000_000_000_100_000, model.SeverityError)
	late.Service = "web"
	late.Labels = model.NewLabels("env", "prod", "path", "/v1/checkout")
	if err := eng.AppendLog(ctx, late); err != nil {
		t.Fatalf("AppendLog late: %v", err)
	}
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("Flush late: %v", err)
	}

	got, stats, err := eng.ScanLogs(ctx, ScanQuery{
		Start: 1_700_000_000_000_050_000,
		End:   1_700_000_000_000_200_000,
		Matchers: []index.LabelMatcher{
			{Type: index.MatchEqual, Key: "service", Value: "web"},
			{Type: index.MatchRegex, Key: "path", Value: "/v1/.*"},
		},
		TextContains: "timeout",
	})
	if err != nil {
		t.Fatalf("ScanLogs: %v", err)
	}
	if stats.BlocksTotal != 2 {
		t.Fatalf("BlocksTotal = %d, want 2", stats.BlocksTotal)
	}
	if stats.BlocksPruned == 0 {
		t.Fatalf("expected pruned blocks, stats=%+v", stats)
	}
	if stats.BlocksScanned != 1 {
		t.Fatalf("BlocksScanned = %d, want 1", stats.BlocksScanned)
	}
	if len(got) != 1 || got[0].Body != "late timeout" {
		t.Fatalf("ScanLogs = %+v", bodies(got))
	}

	window := eng.BlockWindowStats(1_700_000_000_000_050_000, 1_700_000_000_000_200_000)
	if window.BlocksPruned == 0 || window.BlocksScanned != 1 {
		t.Fatalf("BlockWindowStats = %+v", window)
	}
}

func TestScanSpansMemtableAndBlock(t *testing.T) {
	t.Parallel()

	eng := openTestEngine(t, testConfig(t))
	ctx := context.Background()
	trace := testTraceID(9)

	flushed := sampleSpan("GET /v1/pay", 1_700_000_000_000_000_100, trace, testSpanID(3))
	flushed.Labels = model.NewLabels("env", "prod")
	if err := eng.AppendSpan(ctx, flushed); err != nil {
		t.Fatalf("AppendSpan: %v", err)
	}
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	live := sampleSpan("GET /health", 1_700_000_000_000_000_200, trace, testSpanID(4))
	if err := eng.AppendSpan(ctx, live); err != nil {
		t.Fatalf("AppendSpan live: %v", err)
	}

	got, stats, err := eng.ScanSpans(ctx, ScanQuery{
		Matchers: []index.LabelMatcher{
			{Type: index.MatchRegex, Key: "name", Value: "GET /v1/.*"},
		},
	})
	if err != nil {
		t.Fatalf("ScanSpans: %v", err)
	}
	if stats.BlocksScanned != 1 {
		t.Fatalf("BlocksScanned = %d, want 1", stats.BlocksScanned)
	}
	if len(got) != 1 || got[0].Name != "GET /v1/pay" {
		t.Fatalf("ScanSpans = %+v", got)
	}
}
