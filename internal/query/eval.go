package query

import (
	"regexp"
	"strings"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/model"
)

// MatchLog reports whether entry satisfies expr.
// A nil expression matches every entry.
func MatchLog(entry *model.LogEntry, expr cql.Expr) bool {
	return evalLog(entry, expr)
}

// MatchSpan reports whether span satisfies expr.
// A nil expression matches every span.
func MatchSpan(span *model.Span, expr cql.Expr) bool {
	return evalSpan(span, expr)
}

func evalLog(entry *model.LogEntry, expr cql.Expr) bool {
	if expr == nil {
		return true
	}
	if entry == nil {
		return false
	}
	switch e := expr.(type) {
	case *cql.BinaryExpr:
		return evalBinary(e, func(child cql.Expr) bool { return evalLog(entry, child) })
	case *cql.NotExpr:
		if e == nil {
			return true
		}
		return !evalLog(entry, e.Expr)
	case *cql.LabelMatcher:
		return matchField(logField(entry, e.Key), e)
	case *cql.CompareExpr:
		return compareField(entry.Severity, 0, false, logField(entry, e.Field), e)
	case *cql.TextExpr:
		return matchText(logSearchText(entry), e)
	case *cql.ExistsExpr:
		return e != nil && logHasField(entry, e.Field)
	default:
		return false
	}
}

func evalSpan(span *model.Span, expr cql.Expr) bool {
	if expr == nil {
		return true
	}
	if span == nil {
		return false
	}
	switch e := expr.(type) {
	case *cql.BinaryExpr:
		return evalBinary(e, func(child cql.Expr) bool { return evalSpan(span, child) })
	case *cql.NotExpr:
		if e == nil {
			return true
		}
		return !evalSpan(span, e.Expr)
	case *cql.LabelMatcher:
		return matchField(spanField(span, e.Key), e)
	case *cql.CompareExpr:
		return compareField(0, span.StatusCode, true, spanField(span, e.Field), e)
	case *cql.TextExpr:
		return matchText(spanSearchText(span), e)
	case *cql.ExistsExpr:
		return e != nil && spanHasField(span, e.Field)
	default:
		return false
	}
}

func evalBinary(expr *cql.BinaryExpr, eval func(cql.Expr) bool) bool {
	if expr == nil {
		return true
	}
	switch expr.Op {
	case cql.OpAnd:
		return eval(expr.Left) && eval(expr.Right)
	case cql.OpOr:
		return eval(expr.Left) || eval(expr.Right)
	default:
		return false
	}
}

func matchField(fv fieldValue, matcher *cql.LabelMatcher) bool {
	if matcher == nil {
		return true
	}
	got := fv.raw
	switch matcher.Op {
	case cql.MatchEqual:
		return fv.present && equalFoldField(matcher.Key, got, matcher.Value)
	case cql.MatchNotEqual:
		if !fv.present {
			return matcher.Value != ""
		}
		return !equalFoldField(matcher.Key, got, matcher.Value)
	case cql.MatchRegex:
		return fv.present && regexMatch(matcher, got)
	case cql.MatchNotRegex:
		if !fv.present {
			return true
		}
		return !regexMatch(matcher, got)
	default:
		return false
	}
}

func equalFoldField(key, got, want string) bool {
	switch strings.ToLower(key) {
	case "severity", "status", "kind":
		return strings.EqualFold(got, want)
	default:
		return got == want
	}
}

func regexMatch(matcher *cql.LabelMatcher, got string) bool {
	if matcher.Regex != nil {
		return matcher.Regex.MatchString(got)
	}
	re, err := regexp.Compile(matcher.Value)
	if err != nil {
		return false
	}
	return re.MatchString(got)
}

func matchText(text string, expr *cql.TextExpr) bool {
	if expr == nil {
		return true
	}
	hit := textContains(text, expr.Pattern)
	if expr.Negated {
		return !hit
	}
	return hit
}

func textContains(text, pattern string) bool {
	if pattern == "" {
		return true
	}
	if strings.Contains(strings.ToLower(text), strings.ToLower(pattern)) {
		return true
	}
	return tokensContain(text, pattern)
}

func tokensContain(text, pattern string) bool {
	needles := tokenizeQuery(pattern)
	if len(needles) == 0 {
		return false
	}
	have := make(map[string]struct{})
	for _, tok := range tokenizeQuery(text) {
		have[tok] = struct{}{}
	}
	for _, tok := range needles {
		if _, ok := have[tok]; !ok {
			return false
		}
	}
	return true
}

func tokenizeQuery(text string) []string {
	return tokenizeASCII(text)
}

func compareField(sev model.Severity, status model.SpanStatusCode, isSpan bool, fv fieldValue, cmp *cql.CompareExpr) bool {
	if cmp == nil {
		return true
	}
	switch cmp.Value.Kind {
	case cql.ValueSeverity:
		if !strings.EqualFold(cmp.Field, "severity") {
			return false
		}
		return compareOrdered(float64(sev), float64(cmp.Value.Severity), cmp.Op)
	case cql.ValueStatus:
		if !isSpan || !strings.EqualFold(cmp.Field, "status") {
			return false
		}
		return compareOrdered(float64(status), float64(cmp.Value.Status), cmp.Op)
	case cql.ValueDuration:
		if !fv.present || !fv.hasNum {
			return false
		}
		return compareOrdered(fv.num, float64(cmp.Value.Duration.Nanoseconds()), cmp.Op)
	case cql.ValueInt:
		if !fv.present || !fv.hasNum {
			return false
		}
		return compareOrdered(fv.num, float64(cmp.Value.Int), cmp.Op)
	case cql.ValueFloat:
		if !fv.present || !fv.hasNum {
			return false
		}
		return compareOrdered(fv.num, cmp.Value.Float, cmp.Op)
	case cql.ValueString:
		return false
	default:
		return false
	}
}

func compareOrdered(got, want float64, op cql.CompareOp) bool {
	switch op {
	case cql.CmpGt:
		return got > want
	case cql.CmpGte:
		return got >= want
	case cql.CmpLt:
		return got < want
	case cql.CmpLte:
		return got <= want
	default:
		return false
	}
}
