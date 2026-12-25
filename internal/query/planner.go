package query

import (
	"fmt"
	"strings"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/index"
	"github.com/suhr25/chronicle/internal/model"
)

// Planner compiles parsed CQL queries into executable plans.
type Planner struct {
	DefaultLimit int
	MaxLimit     int
}

// NewPlanner returns a Planner with the given default result cap.
// A non-positive default selects DefaultResultLimit. The max cap is
// MaxResultLimit.
func NewPlanner(defaultLimit int) *Planner {
	if defaultLimit <= 0 {
		defaultLimit = DefaultResultLimit
	}
	if defaultLimit > MaxResultLimit {
		defaultLimit = MaxResultLimit
	}
	return &Planner{DefaultLimit: defaultLimit, MaxLimit: MaxResultLimit}
}

// Plan compiles q for the execution window [start, end].
// requestTarget is used when q.Target is automatic. requestLimit overrides
// the planner default when positive and the query has no limit stage.
func (p *Planner) Plan(q *cql.Query, start, end int64, requestTarget cql.Target, requestLimit int) (*Plan, error) {
	if q == nil {
		return nil, fmt.Errorf("%w: nil query", ErrInvalidRequest)
	}
	if start < 0 || end < 0 {
		return nil, fmt.Errorf("%w: negative time bound", ErrInvalidRequest)
	}
	if start > 0 && end > 0 && end < start {
		return nil, fmt.Errorf("%w: end before start", ErrInvalidRequest)
	}

	limit := p.defaultLimit()
	if requestLimit > 0 {
		limit = requestLimit
	}
	if limit > p.maxLimit() {
		limit = p.maxLimit()
	}

	target, err := resolveTarget(q.Target, requestTarget)
	if err != nil {
		return nil, err
	}

	plan := &Plan{
		Query:        q,
		Target:       target,
		Start:        start,
		End:          end,
		DefaultLimit: limit,
		MaxLimit:     p.maxLimit(),
		Filter:       q.Filter,
		Pipeline:     append([]cql.Stage(nil), q.Pipeline...),
		Pushdown:     extractPushdown(q.Filter),
	}
	return plan, nil
}

func (p *Planner) defaultLimit() int {
	if p == nil || p.DefaultLimit <= 0 {
		return DefaultResultLimit
	}
	if p.DefaultLimit > MaxResultLimit {
		return MaxResultLimit
	}
	return p.DefaultLimit
}

func (p *Planner) maxLimit() int {
	if p == nil || p.MaxLimit <= 0 {
		return MaxResultLimit
	}
	return p.MaxLimit
}

func resolveTarget(queryTarget, requestTarget cql.Target) (cql.Target, error) {
	switch queryTarget {
	case cql.TargetLogs, cql.TargetSpans:
		return queryTarget, nil
	case cql.TargetAuto:
		switch requestTarget {
		case cql.TargetLogs, cql.TargetSpans:
			return requestTarget, nil
		case cql.TargetAuto:
			return cql.TargetLogs, nil
		default:
			return cql.TargetAuto, fmt.Errorf("%w: unknown request target", ErrInvalidRequest)
		}
	default:
		return cql.TargetAuto, fmt.Errorf("%w: unknown query target", ErrInvalidRequest)
	}
}

func extractPushdown(expr cql.Expr) Pushdown {
	var pd Pushdown
	for _, pred := range conjuncts(expr) {
		applyPushdown(&pd, pred)
	}
	return pd
}

func conjuncts(expr cql.Expr) []cql.Expr {
	if expr == nil {
		return nil
	}
	bin, ok := expr.(*cql.BinaryExpr)
	if !ok || bin.Op != cql.OpAnd {
		return []cql.Expr{expr}
	}
	out := conjuncts(bin.Left)
	out = append(out, conjuncts(bin.Right)...)
	return out
}

func applyPushdown(pd *Pushdown, expr cql.Expr) {
	switch e := expr.(type) {
	case *cql.LabelMatcher:
		applyMatcherPushdown(pd, e)
	case *cql.TextExpr:
		if e == nil || e.Negated || e.Pattern == "" {
			return
		}
		if pd.TextContains == "" {
			pd.TextContains = e.Pattern
		}
		pd.Tokens = append(pd.Tokens, index.Tokenize(e.Pattern)...)
	case *cql.CompareExpr:
		applyComparePushdown(pd, e)
	case *cql.BinaryExpr, *cql.NotExpr, *cql.ExistsExpr:
		return
	}
}

func applyMatcherPushdown(pd *Pushdown, matcher *cql.LabelMatcher) {
	if matcher == nil {
		return
	}
	switch matcher.Op {
	case cql.MatchEqual:
		pd.Matchers = append(pd.Matchers, index.LabelMatcher{
			Type:  index.MatchEqual,
			Key:   matcher.Key,
			Value: matcher.Value,
		})
		if strings.EqualFold(matcher.Key, "service") && pd.Service == "" {
			pd.Service = matcher.Value
		}
	case cql.MatchRegex:
		pd.Matchers = append(pd.Matchers, index.LabelMatcher{
			Type:  index.MatchRegex,
			Key:   matcher.Key,
			Value: matcher.Value,
		})
	case cql.MatchNotEqual, cql.MatchNotRegex:
		return
	}
}

func applyComparePushdown(pd *Pushdown, cmp *cql.CompareExpr) {
	if cmp == nil {
		return
	}
	switch strings.ToLower(cmp.Field) {
	case "severity":
		if cmp.Value.Kind != cql.ValueSeverity {
			return
		}
		switch cmp.Op {
		case cql.CmpGte:
			applyMinSeverity(pd, cmp.Value.Severity)
		case cql.CmpGt:
			if cmp.Value.Severity < model.SeverityFatal {
				applyMinSeverity(pd, cmp.Value.Severity+1)
			}
		case cql.CmpLt, cql.CmpLte:
			return
		}
	case "duration":
		nanos := durationNanos(cmp.Value)
		if nanos <= 0 {
			return
		}
		switch cmp.Op {
		case cql.CmpGt:
			if nanos+1 > pd.MinDuration {
				pd.MinDuration = nanos + 1
			}
		case cql.CmpGte:
			if nanos > pd.MinDuration {
				pd.MinDuration = nanos
			}
		case cql.CmpLt, cql.CmpLte:
			return
		}
	}
}

func applyMinSeverity(pd *Pushdown, sev model.Severity) {
	if pd.MinSeverity == nil || sev > *pd.MinSeverity {
		copied := sev
		pd.MinSeverity = &copied
	}
}

func durationNanos(v cql.Value) int64 {
	switch v.Kind {
	case cql.ValueDuration:
		return v.Duration.Nanoseconds()
	case cql.ValueInt:
		return v.Int
	case cql.ValueFloat:
		return int64(v.Float)
	case cql.ValueString, cql.ValueSeverity, cql.ValueStatus:
		return 0
	default:
		return 0
	}
}
