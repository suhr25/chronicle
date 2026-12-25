package tail

import (
	"fmt"
	"strings"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/query"
)

// Target selects which accepted records a subscriber receives.
type Target string

// Subscriber targets. TargetLogs is the default when a request omits target.
const (
	TargetLogs  Target = "logs"
	TargetSpans Target = "spans"
	TargetAll   Target = "all"
)

// Filter is a compiled live-tail subscription predicate.
type Filter struct {
	Target      Target
	Query       string
	queryTarget cql.Target
	expr        cql.Expr
}

// ParseTarget converts a request target into a Target. An empty value selects logs.
func ParseTarget(raw string) (Target, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(TargetLogs):
		return TargetLogs, nil
	case string(TargetSpans):
		return TargetSpans, nil
	case string(TargetAll):
		return TargetAll, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidTarget, raw)
	}
}

// CompileFilter parses query as a CQL predicate for target.
// An empty query matches every record allowed by target. Pipeline stages and
// CQL targets that conflict with target are rejected.
func CompileFilter(rawQuery string, target Target) (Filter, error) {
	if target == "" {
		target = TargetLogs
	}
	switch target {
	case TargetLogs, TargetSpans, TargetAll:
	default:
		return Filter{}, fmt.Errorf("%w: %q", ErrInvalidTarget, target)
	}

	filter := Filter{
		Target:      target,
		Query:       strings.TrimSpace(rawQuery),
		queryTarget: cql.TargetAuto,
	}
	if filter.Query == "" {
		return filter, nil
	}

	parsed, err := cql.Parse(filter.Query)
	if err != nil {
		return Filter{}, err
	}
	if len(parsed.Pipeline) > 0 {
		return Filter{}, fmt.Errorf("%w", ErrPipelineUnsupported)
	}
	if err := compatibleTarget(target, parsed.Target); err != nil {
		return Filter{}, err
	}
	filter.queryTarget = parsed.Target
	filter.expr = parsed.Filter
	return filter, nil
}

func compatibleTarget(target Target, queryTarget cql.Target) error {
	switch queryTarget {
	case cql.TargetAuto:
		return nil
	case cql.TargetLogs:
		if target == TargetSpans {
			return fmt.Errorf("%w: query selects logs", ErrTargetMismatch)
		}
		return nil
	case cql.TargetSpans:
		if target == TargetLogs {
			return fmt.Errorf("%w: query selects spans", ErrTargetMismatch)
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown query target", ErrInvalidFilter)
	}
}

func (f Filter) matchLog(entry *model.LogEntry) bool {
	if f.Target == TargetSpans || f.queryTarget == cql.TargetSpans {
		return false
	}
	return query.MatchLog(entry, f.expr)
}

func (f Filter) matchSpan(span *model.Span) bool {
	if f.Target == TargetLogs || f.queryTarget == cql.TargetLogs {
		return false
	}
	return query.MatchSpan(span, f.expr)
}
