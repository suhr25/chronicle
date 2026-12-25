package memtable

import (
	"errors"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func TestManagerRotateAndMarkFlushed(t *testing.T) {
	t.Parallel()

	mgr, err := NewManager(Options{ShardCount: 4, MaxBytes: 1 << 30})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	entry := sampleLog("active", 1_700_000_000_000_000_000, model.NewLabels("env", "prod"))
	if err := mgr.InsertLog(&entry, 1); err != nil {
		t.Fatalf("InsertLog: %v", err)
	}

	first := mgr.Active()
	snap := mgr.Rotate()
	if snap == nil {
		t.Fatal("nil snapshot")
	}
	if snap.ID != first.ID() {
		t.Fatalf("snapshot id = %d, want %d", snap.ID, first.ID())
	}
	if mgr.Active() == first {
		t.Fatal("rotate should install a new active table")
	}
	if mgr.Active().LogCount() != 0 {
		t.Fatal("new active table should be empty")
	}
	if err := first.InsertLog(&entry, 2); !errors.Is(err, ErrTableFrozen) {
		t.Fatalf("write to rotated table = %v", err)
	}

	frozen := mgr.Frozen()
	if len(frozen) != 1 || frozen[0].ID != snap.ID {
		t.Fatalf("frozen = %+v", frozen)
	}

	next := sampleLog("next", 1_700_000_000_000_000_100, nil)
	if err := mgr.InsertLog(&next, 2); err != nil {
		t.Fatalf("InsertLog after rotate: %v", err)
	}
	if got := mgr.QueryLogs(LogFilter{}); len(got) != 2 {
		t.Fatalf("manager query logs = %d", len(got))
	}

	second := mgr.Rotate()
	if len(mgr.Frozen()) != 2 {
		t.Fatalf("frozen count = %d", len(mgr.Frozen()))
	}
	mgr.MarkFlushed(snap.ID)
	left := mgr.Frozen()
	if len(left) != 1 || left[0].ID != second.ID {
		t.Fatalf("after MarkFlushed = %+v", left)
	}
	mgr.MarkFlushed(999)
	if len(mgr.Frozen()) != 1 {
		t.Fatal("unknown id should be ignored")
	}
	mgr.MarkFlushed(second.ID)
	if mgr.Frozen() != nil {
		t.Fatalf("expected empty frozen queue, got %d", len(mgr.Frozen()))
	}
}

func TestManagerQueriesAcrossActiveAndFrozen(t *testing.T) {
	t.Parallel()

	mgr, err := NewManager(Options{ShardCount: 2})
	if err != nil {
		t.Fatal(err)
	}

	trace := mustTrace(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	first := sampleSpan("first", 100, trace, mustSpanID(t, "1111111111111111"))
	if err := mgr.InsertSpan(&first, 1); err != nil {
		t.Fatal(err)
	}
	logA := sampleLog("frozen-log", 90, nil)
	if err := mgr.InsertLog(&logA, 2); err != nil {
		t.Fatal(err)
	}
	mgr.Rotate()

	second := sampleSpan("second", 200, trace, mustSpanID(t, "2222222222222222"))
	if err := mgr.InsertSpan(&second, 3); err != nil {
		t.Fatal(err)
	}
	logB := sampleLog("active-log", 190, nil)
	if err := mgr.InsertLog(&logB, 4); err != nil {
		t.Fatal(err)
	}

	logs := mgr.QueryLogs(LogFilter{})
	if len(logs) != 2 || logs[0].Body != "frozen-log" || logs[1].Body != "active-log" {
		t.Fatalf("manager logs = %v", bodies(logs))
	}
	spans := mgr.QuerySpans(SpanFilter{TraceID: trace})
	if len(spans) != 2 {
		t.Fatalf("manager spans = %d", len(spans))
	}
	got := mgr.GetTrace(trace)
	if len(got) != 2 || got[0].Name != "first" || got[1].Name != "second" {
		t.Fatalf("manager GetTrace = %v", names(got))
	}
}

func TestNewManagerInvalidOptions(t *testing.T) {
	t.Parallel()

	if _, err := NewManager(Options{ShardCount: -4}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("error = %v", err)
	}
}
