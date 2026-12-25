package trace

import (
	"reflect"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func TestBuildWaterfallEmpty(t *testing.T) {
	t.Parallel()

	wf := BuildWaterfall(nil)
	if wf == nil {
		t.Fatal("expected non-nil waterfall")
	}
	if wf.SpanCount != 0 || len(wf.Roots) != 0 || len(wf.Flatten()) != 0 {
		t.Fatalf("empty waterfall = %+v", wf)
	}
}

func TestBuildWaterfallNestedMultiService(t *testing.T) {
	t.Parallel()

	spans := []model.Span{
		spanAt(1, 3, 2, "payments", "charge", 30, 70, model.SpanStatusOk),
		spanAt(1, 1, 0, "gateway", "POST /checkout", 0, 100, model.SpanStatusOk),
		spanAt(1, 2, 1, "checkout", "place-order", 10, 90, model.SpanStatusOk),
		spanAt(1, 4, 2, "inventory", "reserve", 40, 60, model.SpanStatusError),
	}
	wf := BuildWaterfall(spans)
	if wf.TraceID != testTraceID(1) {
		t.Fatalf("TraceID = %s", wf.TraceID)
	}
	if wf.StartTime != 0 || wf.EndTime != 100 || wf.Duration != 100 {
		t.Fatalf("window = [%d,%d] duration %d", wf.StartTime, wf.EndTime, wf.Duration)
	}
	if wf.SpanCount != 4 || wf.ErrorCount != 1 {
		t.Fatalf("counts span=%d error=%d", wf.SpanCount, wf.ErrorCount)
	}
	if wf.RootService != "gateway" || wf.RootOperation != "POST /checkout" {
		t.Fatalf("root = %s %s", wf.RootService, wf.RootOperation)
	}
	wantServices := []string{"checkout", "gateway", "inventory", "payments"}
	if !reflect.DeepEqual(wf.Services, wantServices) {
		t.Fatalf("Services = %v, want %v", wf.Services, wantServices)
	}
	if len(wf.Roots) != 1 {
		t.Fatalf("roots = %d", len(wf.Roots))
	}

	flat := wf.Flatten()
	if got := flattenIDs(flat); !reflect.DeepEqual(got, []int{1, 2, 3, 4}) {
		t.Fatalf("flatten order = %v", got)
	}
	root := nodeByID(flat, 1)
	checkout := nodeByID(flat, 2)
	payments := nodeByID(flat, 3)
	inventory := nodeByID(flat, 4)
	if root.Depth != 0 || checkout.Depth != 1 || payments.Depth != 2 || inventory.Depth != 2 {
		t.Fatalf("depths root=%d checkout=%d payments=%d inventory=%d", root.Depth, checkout.Depth, payments.Depth, inventory.Depth)
	}
	if checkout.StartOffset != 10 || payments.StartOffset != 30 {
		t.Fatalf("offsets checkout=%d payments=%d", checkout.StartOffset, payments.StartOffset)
	}
	if !inventory.HasError || root.HasError {
		t.Fatal("error flags mismatch")
	}
	if payments.Duration != 40 || inventory.Duration != 20 {
		t.Fatalf("durations payments=%d inventory=%d", payments.Duration, inventory.Duration)
	}
}

func TestBuildWaterfallParallelSelfTimeUnion(t *testing.T) {
	t.Parallel()

	spans := []model.Span{
		spanAt(1, 1, 0, "api", "root", 0, 100, model.SpanStatusOk),
		spanAt(1, 2, 1, "api", "left", 10, 40, model.SpanStatusOk),
		spanAt(1, 3, 1, "api", "right", 30, 60, model.SpanStatusOk),
	}
	wf := BuildWaterfall(spans)
	root := wf.Roots[0]
	if root.SelfTime != 50 {
		t.Fatalf("overlapping sibling SelfTime = %d, want 50", root.SelfTime)
	}

	spans = []model.Span{
		spanAt(1, 1, 0, "api", "root", 0, 100, model.SpanStatusOk),
		spanAt(1, 2, 1, "api", "left", 10, 30, model.SpanStatusOk),
		spanAt(1, 3, 1, "api", "right", 50, 70, model.SpanStatusOk),
	}
	wf = BuildWaterfall(spans)
	if wf.Roots[0].SelfTime != 60 {
		t.Fatalf("gapped sibling SelfTime = %d, want 60", wf.Roots[0].SelfTime)
	}

	spans = []model.Span{
		spanAt(1, 1, 0, "api", "root", 0, 100, model.SpanStatusOk),
		spanAt(1, 2, 1, "api", "cover-a", 0, 80, model.SpanStatusOk),
		spanAt(1, 3, 1, "api", "cover-b", 20, 100, model.SpanStatusOk),
	}
	wf = BuildWaterfall(spans)
	if wf.Roots[0].SelfTime != 0 {
		t.Fatalf("full-cover SelfTime = %d, want 0", wf.Roots[0].SelfTime)
	}
}

func TestBuildWaterfallCriticalPath(t *testing.T) {
	t.Parallel()

	spans := []model.Span{
		spanAt(1, 1, 0, "gateway", "POST /checkout", 0, 100, model.SpanStatusOk),
		spanAt(1, 2, 1, "auth", "verify", 0, 20, model.SpanStatusOk),
		spanAt(1, 3, 1, "checkout", "place-order", 20, 90, model.SpanStatusOk),
		spanAt(1, 4, 3, "db", "query", 25, 85, model.SpanStatusOk),
		spanAt(1, 5, 1, "cache", "get", 10, 15, model.SpanStatusOk),
	}
	wf := BuildWaterfall(spans)
	flat := wf.Flatten()
	critical := map[int]bool{}
	for _, node := range flat {
		id := int(node.Span.SpanID[6])<<8 | int(node.Span.SpanID[7])
		critical[id] = node.OnCriticalPath
	}
	if !critical[1] || !critical[3] || !critical[4] {
		t.Fatalf("critical path missing expected spans: %v", critical)
	}
	if critical[2] || critical[5] {
		t.Fatalf("critical path included side work: %v", critical)
	}
}

func TestBuildWaterfallOrphanAndMultiRoot(t *testing.T) {
	t.Parallel()

	spans := []model.Span{
		spanAt(1, 1, 0, "gateway", "root-a", 0, 40, model.SpanStatusOk),
		spanAt(1, 2, 0, "worker", "root-b", 10, 80, model.SpanStatusOk),
		spanAt(1, 3, 9, "orphan", "lost", 20, 30, model.SpanStatusOk),
	}
	wf := BuildWaterfall(spans)
	if len(wf.Roots) != 3 {
		t.Fatalf("roots = %d, want 3", len(wf.Roots))
	}
	orphan := nodeByID(wf.Flatten(), 3)
	if orphan == nil || !orphan.Orphan {
		t.Fatal("expected orphan flag")
	}
	if !containsWarning(wf.Warnings, "orphan span") {
		t.Fatalf("warnings = %v", wf.Warnings)
	}
	if !containsWarning(wf.Warnings, "multiple root spans") {
		t.Fatalf("warnings = %v", wf.Warnings)
	}
	if wf.RootService != "gateway" {
		t.Fatalf("RootService = %s, want gateway", wf.RootService)
	}
	if !nodeByID(wf.Flatten(), 2).OnCriticalPath {
		t.Fatal("later-ending root should be on the critical path")
	}
}

func TestBuildWaterfallCycleSafety(t *testing.T) {
	t.Parallel()

	spans := []model.Span{
		spanAt(1, 1, 2, "a", "one", 0, 10, model.SpanStatusOk),
		spanAt(1, 2, 1, "b", "two", 1, 9, model.SpanStatusOk),
		spanAt(1, 3, 3, "c", "self", 2, 8, model.SpanStatusOk),
	}
	wf := BuildWaterfall(spans)
	flat := wf.Flatten()
	if len(flat) != 3 {
		t.Fatalf("flatten = %d, want 3", len(flat))
	}
	if !containsWarning(wf.Warnings, "cycle detected") {
		t.Fatalf("warnings = %v", wf.Warnings)
	}
	seen := map[int]int{}
	for _, node := range flat {
		id := int(node.Span.SpanID[6])<<8 | int(node.Span.SpanID[7])
		seen[id]++
	}
	if seen[1] != 1 || seen[2] != 1 || seen[3] != 1 {
		t.Fatalf("cycle traversal visited nodes more than once: %v", seen)
	}
}

func TestBuildWaterfallClockSkew(t *testing.T) {
	t.Parallel()

	spans := []model.Span{
		spanAt(1, 1, 0, "api", "root", 100, 200, model.SpanStatusOk),
		spanAt(1, 2, 1, "api", "early", 90, 150, model.SpanStatusOk),
		spanAt(1, 3, 1, "api", "late", 160, 210, model.SpanStatusOk),
	}
	wf := BuildWaterfall(spans)
	early := nodeByID(wf.Flatten(), 2)
	late := nodeByID(wf.Flatten(), 3)
	if !early.ClockSkew || !late.ClockSkew {
		t.Fatalf("clock skew flags early=%v late=%v", early.ClockSkew, late.ClockSkew)
	}
	if !containsWarning(wf.Warnings, "clock skew") {
		t.Fatalf("warnings = %v", wf.Warnings)
	}
	if wf.Roots[0].SelfTime < 0 {
		t.Fatalf("self time went negative: %d", wf.Roots[0].SelfTime)
	}
}

func TestBuildWaterfallDeterministicOrder(t *testing.T) {
	t.Parallel()

	a := []model.Span{
		spanAt(1, 3, 1, "c", "c", 10, 20, model.SpanStatusOk),
		spanAt(1, 1, 0, "a", "a", 0, 50, model.SpanStatusOk),
		spanAt(1, 2, 1, "b", "b", 10, 30, model.SpanStatusOk),
	}
	b := []model.Span{a[2], a[0], a[1]}
	left := flattenIDs(BuildWaterfall(a).Flatten())
	right := flattenIDs(BuildWaterfall(b).Flatten())
	if !reflect.DeepEqual(left, right) {
		t.Fatalf("order %v vs %v", left, right)
	}
	if !reflect.DeepEqual(left, []int{1, 2, 3}) {
		t.Fatalf("flatten = %v, want start-time then span id", left)
	}
}

func TestFlattenNilWaterfall(t *testing.T) {
	t.Parallel()

	if got := (*Waterfall)(nil).Flatten(); len(got) != 0 {
		t.Fatalf("nil flatten = %v", got)
	}
}
