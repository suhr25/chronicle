package compaction

import (
	"testing"
	"time"
)

func TestPlanGroupsSmallBlocks(t *testing.T) {
	t.Parallel()

	blocks := []Info{
		{ID: "c", MinTime: 300, MaxTime: 399, Bytes: 100},
		{ID: "a", MinTime: 100, MaxTime: 199, Bytes: 100},
		{ID: "b", MinTime: 200, MaxTime: 299, Bytes: 100},
	}
	groups, err := Plan(blocks, Config{MinBlocks: 2, MaxBlocks: 8, TargetBlockBytes: 1000})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(groups) != 1 {
		t.Fatalf("groups = %d, want 1", len(groups))
	}
	ids := groups[0].IDs()
	if len(ids) != 3 || ids[0] != "a" || ids[1] != "b" || ids[2] != "c" {
		t.Fatalf("group ids = %v, want [a b c]", ids)
	}
}

func TestPlanSkipsOptimalBlocks(t *testing.T) {
	t.Parallel()

	blocks := []Info{
		{ID: "big", MinTime: 100, MaxTime: 200, Bytes: 5000, CompactionLevel: 1},
		{ID: "small-a", MinTime: 300, MaxTime: 350, Bytes: 100},
		{ID: "small-b", MinTime: 360, MaxTime: 400, Bytes: 100},
	}
	groups, err := Plan(blocks, Config{MinBlocks: 2, MaxBlocks: 4, TargetBlockBytes: 1000})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(groups) != 1 {
		t.Fatalf("groups = %d, want 1", len(groups))
	}
	ids := groups[0].IDs()
	if len(ids) != 2 || ids[0] != "small-a" || ids[1] != "small-b" {
		t.Fatalf("group ids = %v, want small blocks only", ids)
	}
}

func TestPlanIncludesOverlappingLargeBlocks(t *testing.T) {
	t.Parallel()

	blocks := []Info{
		{ID: "left", MinTime: 100, MaxTime: 250, Bytes: 5000, CompactionLevel: 1},
		{ID: "right", MinTime: 200, MaxTime: 400, Bytes: 5000, CompactionLevel: 1},
	}
	groups, err := Plan(blocks, Config{MinBlocks: 2, MaxBlocks: 4, TargetBlockBytes: 1000})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(groups) != 1 || len(groups[0].Blocks) != 2 {
		t.Fatalf("expected overlapping large blocks to compact, got %+v", groups)
	}
}

func TestPlanRespectsMaxBlocksAndSpan(t *testing.T) {
	t.Parallel()

	blocks := []Info{
		{ID: "a", MinTime: 0, MaxTime: 10, Bytes: 10},
		{ID: "b", MinTime: 20, MaxTime: 30, Bytes: 10},
		{ID: "c", MinTime: 40, MaxTime: 50, Bytes: 10},
		{ID: "d", MinTime: 60, MaxTime: 70, Bytes: 10},
	}
	groups, err := Plan(blocks, Config{
		MinBlocks:        2,
		MaxBlocks:        2,
		TargetBlockBytes: 1000,
		MaxBlockSpan:     35 * time.Nanosecond,
	})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(groups) != 2 {
		t.Fatalf("groups = %d, want 2", len(groups))
	}
	if got := groups[0].IDs(); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("first group = %v", got)
	}
	if got := groups[1].IDs(); len(got) != 2 || got[0] != "c" || got[1] != "d" {
		t.Fatalf("second group = %v", got)
	}
}

func TestPlanRequiresMinBlocks(t *testing.T) {
	t.Parallel()

	groups, err := Plan([]Info{{ID: "only", MinTime: 1, MaxTime: 2, Bytes: 10}}, Config{MinBlocks: 2})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(groups) != 0 {
		t.Fatalf("expected no groups, got %+v", groups)
	}
}

func TestPlanRejectsInvalidConfig(t *testing.T) {
	t.Parallel()

	if _, err := Plan(nil, Config{MinBlocks: -1}); err == nil {
		t.Fatal("expected invalid min blocks")
	}
	if _, err := Plan(nil, Config{MinBlocks: 4, MaxBlocks: 2}); err == nil {
		t.Fatal("expected max < min to fail")
	}
}

func TestPlanExpired(t *testing.T) {
	t.Parallel()

	now := time.Unix(0, 1_000)
	blocks := []Info{
		{ID: "old", MinTime: 10, MaxTime: 100, MaxLSN: 4},
		{ID: "edge", MinTime: 400, MaxTime: 500, MaxLSN: 8},
		{ID: "fresh", MinTime: 800, MaxTime: 900, MaxLSN: 12},
	}
	expired := PlanExpired(blocks, now, 500*time.Nanosecond)
	if len(expired) != 1 || expired[0].ID != "old" {
		t.Fatalf("expired = %+v, want old", expired)
	}
	if PlanExpired(blocks, now, 0) != nil {
		t.Fatal("zero ttl should disable expiration")
	}
	if MaxLSN(blocks) != 12 {
		t.Fatalf("MaxLSN = %d, want 12", MaxLSN(blocks))
	}
}

func TestStatsCounters(t *testing.T) {
	t.Parallel()

	var stats Stats
	stats.AddRun(3, 1, 40)
	stats.AddExpired(2, 15)
	stats.AddError()
	got := stats.Snapshot()
	if got.Runs != 1 || got.BlocksCompacted != 3 || got.BlocksProduced != 1 {
		t.Fatalf("compaction counters = %+v", got)
	}
	if got.BlocksExpired != 2 || got.BytesReclaimed != 55 || got.Errors != 1 {
		t.Fatalf("retention counters = %+v", got)
	}
}
