package query

import (
	"testing"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/index"
	"github.com/suhr25/chronicle/internal/model"
)

func TestPlannerPushdownAndTarget(t *testing.T) {
	t.Parallel()

	planner := NewPlanner(50)
	q := mustParse(t, `logs service="api" env="prod" path=~"/v1/.*" ~"timeout" severity>=error status!="ok" or host="x"`)
	// The OR makes the whole filter non-conjunctive at the root, so only a
	// fully conjunctive query should push matchers.
	plan, err := planner.Plan(q, 10, 20, cql.TargetAuto, 0)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Target != cql.TargetLogs {
		t.Fatalf("target = %v", plan.Target)
	}

	q = mustParse(t, `service="api" env="prod" path=~"/v1/.*" ~"timeout" severity>=error`)
	plan, err = planner.Plan(q, 10, 20, cql.TargetSpans, 25)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Target != cql.TargetSpans {
		t.Fatalf("request target = %v, want spans", plan.Target)
	}
	if plan.DefaultLimit != 25 {
		t.Fatalf("limit = %d, want 25", plan.DefaultLimit)
	}
	if plan.Pushdown.Service != "api" {
		t.Fatalf("service pushdown = %q", plan.Pushdown.Service)
	}
	if plan.Pushdown.TextContains != "timeout" {
		t.Fatalf("text pushdown = %q", plan.Pushdown.TextContains)
	}
	if plan.Pushdown.MinSeverity == nil || *plan.Pushdown.MinSeverity != model.SeverityError {
		t.Fatalf("min severity = %v", plan.Pushdown.MinSeverity)
	}
	if !hasMatcher(plan.Pushdown.Matchers, index.MatchEqual, "env", "prod") {
		t.Fatalf("missing env matcher: %+v", plan.Pushdown.Matchers)
	}
	if !hasMatcher(plan.Pushdown.Matchers, index.MatchRegex, "path", "/v1/.*") {
		t.Fatalf("missing path regex: %+v", plan.Pushdown.Matchers)
	}

	q = mustParse(t, `service="api" or service="web"`)
	plan, err = planner.Plan(q, 0, 0, cql.TargetAuto, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Pushdown.Matchers) != 0 {
		t.Fatalf("OR query should not push matchers: %+v", plan.Pushdown.Matchers)
	}

	q = mustParse(t, `spans duration>200ms`)
	plan, err = planner.Plan(q, 0, 0, cql.TargetLogs, 0)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Target != cql.TargetSpans {
		t.Fatalf("explicit target = %v", plan.Target)
	}
	if plan.Pushdown.MinDuration != (200_000_000 + 1) {
		t.Fatalf("min duration = %d", plan.Pushdown.MinDuration)
	}
}

func TestPlannerRejectsInvalidWindow(t *testing.T) {
	t.Parallel()

	planner := NewPlanner(0)
	q := mustParse(t, `logs`)
	if _, err := planner.Plan(q, 20, 10, cql.TargetAuto, 0); err == nil {
		t.Fatal("expected inverted window error")
	}
	if _, err := planner.Plan(nil, 0, 0, cql.TargetAuto, 0); err == nil {
		t.Fatal("expected nil query error")
	}
}

func hasMatcher(matchers []index.LabelMatcher, typ index.MatchType, key, value string) bool {
	for _, matcher := range matchers {
		if matcher.Type == typ && matcher.Key == key && matcher.Value == value {
			return true
		}
	}
	return false
}
