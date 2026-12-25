package cql

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

// Target selects the record kind a query runs against.
type Target int

// Query targets. TargetAuto leaves the choice to the evaluator.
const (
	TargetAuto Target = iota
	TargetLogs
	TargetSpans
)

// String returns the CQL keyword for t, or empty for TargetAuto.
func (t Target) String() string {
	switch t {
	case TargetLogs:
		return "logs"
	case TargetSpans:
		return "spans"
	default:
		return ""
	}
}

// Query is a parsed CQL statement.
type Query struct {
	Target   Target
	Filter   Expr
	Pipeline []Stage
}

// Format returns a deterministic CQL rendering of q.
func (q *Query) Format() string {
	if q == nil {
		return ""
	}
	var b strings.Builder
	if name := q.Target.String(); name != "" {
		b.WriteString(name)
	}
	if q.Filter != nil {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(q.Filter.String())
	}
	for _, stage := range q.Pipeline {
		if stage == nil {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString("| ")
		b.WriteString(stage.String())
	}
	return b.String()
}

// String implements fmt.Stringer using Format.
func (q *Query) String() string {
	return q.Format()
}

// Expr is a CQL filter expression.
type Expr interface {
	fmt.Stringer
	exprNode()
}

// Stage is a CQL pipeline stage.
type Stage interface {
	fmt.Stringer
	stageNode()
}

// BinaryOp is a boolean connective.
type BinaryOp int

// Boolean operators. AND binds tighter than OR.
const (
	OpAnd BinaryOp = iota
	OpOr
)

// String returns the CQL keyword for op.
func (op BinaryOp) String() string {
	if op == OpOr {
		return "or"
	}
	return "and"
}

// BinaryExpr combines two expressions with AND or OR.
type BinaryExpr struct {
	Op    BinaryOp
	Left  Expr
	Right Expr
}

func (*BinaryExpr) exprNode() {}

// String returns a parenthesized rendering when needed for precedence.
func (e *BinaryExpr) String() string {
	if e == nil {
		return ""
	}
	left := formatChild(e.Left, e.Op, false)
	right := formatChild(e.Right, e.Op, true)
	return left + " " + e.Op.String() + " " + right
}

// NotExpr negates an expression.
type NotExpr struct {
	Expr Expr
}

func (*NotExpr) exprNode() {}

// String returns the negated expression.
func (e *NotExpr) String() string {
	if e == nil || e.Expr == nil {
		return "not"
	}
	inner := e.Expr.String()
	if needsNotParen(e.Expr) {
		inner = "(" + inner + ")"
	}
	return "not " + inner
}

// MatchOp is a label matcher operator.
type MatchOp int

// Label match operators.
const (
	MatchEqual MatchOp = iota
	MatchNotEqual
	MatchRegex
	MatchNotRegex
)

// String returns the CQL operator for op.
func (op MatchOp) String() string {
	switch op {
	case MatchNotEqual:
		return "!="
	case MatchRegex:
		return "=~"
	case MatchNotRegex:
		return "!~"
	default:
		return "="
	}
}

// LabelMatcher compares a label or field with a string value.
type LabelMatcher struct {
	Key   string
	Op    MatchOp
	Value string
	Regex *regexp.Regexp
}

func (*LabelMatcher) exprNode() {}

// String returns the matcher in canonical quoted form.
func (e *LabelMatcher) String() string {
	if e == nil {
		return ""
	}
	return e.Key + e.Op.String() + quoteString(e.Value)
}

// CompareOp is an ordered comparison operator.
type CompareOp int

// Ordered comparison operators.
const (
	CmpGt CompareOp = iota
	CmpGte
	CmpLt
	CmpLte
)

// String returns the CQL operator for op.
func (op CompareOp) String() string {
	switch op {
	case CmpGte:
		return ">="
	case CmpLt:
		return "<"
	case CmpLte:
		return "<="
	default:
		return ">"
	}
}

// ValueKind classifies a comparison operand.
type ValueKind int

// Comparison operand kinds.
const (
	ValueString ValueKind = iota
	ValueInt
	ValueFloat
	ValueDuration
	ValueSeverity
	ValueStatus
)

// Value is a typed comparison operand.
type Value struct {
	Kind     ValueKind
	Str      string
	Int      int64
	Float    float64
	Duration time.Duration
	Severity model.Severity
	Status   model.SpanStatusCode
}

// String returns the canonical CQL rendering of v.
func (v Value) String() string {
	switch v.Kind {
	case ValueInt:
		return strconv.FormatInt(v.Int, 10)
	case ValueFloat:
		return strconv.FormatFloat(v.Float, 'f', -1, 64)
	case ValueDuration:
		return formatDuration(v.Duration)
	case ValueSeverity:
		return v.Severity.String()
	case ValueStatus:
		return v.Status.String()
	default:
		return quoteString(v.Str)
	}
}

// CompareExpr is an ordered comparison such as severity >= error.
type CompareExpr struct {
	Field string
	Op    CompareOp
	Value Value
}

func (*CompareExpr) exprNode() {}

// String returns the comparison in canonical form.
func (e *CompareExpr) String() string {
	if e == nil {
		return ""
	}
	return e.Field + e.Op.String() + e.Value.String()
}

// TextExpr is a full-text search predicate.
type TextExpr struct {
	Pattern string
	Negated bool
}

func (*TextExpr) exprNode() {}

// String returns the text predicate.
func (e *TextExpr) String() string {
	if e == nil {
		return ""
	}
	if e.Negated {
		return "!" + quoteString(e.Pattern)
	}
	return "~" + quoteString(e.Pattern)
}

// ExistsExpr requires a field to be present.
type ExistsExpr struct {
	Field string
}

func (*ExistsExpr) exprNode() {}

// String returns has(field).
func (e *ExistsExpr) String() string {
	if e == nil {
		return ""
	}
	return "has(" + e.Field + ")"
}

// AggFunc is an aggregation function.
type AggFunc int

// Aggregation functions supported by pipeline stages.
const (
	AggCount AggFunc = iota
	AggRate
	AggSum
	AggAvg
	AggMin
	AggMax
	AggP50
	AggP90
	AggP95
	AggP99
)

// String returns the CQL name of f.
func (f AggFunc) String() string {
	switch f {
	case AggRate:
		return "rate"
	case AggSum:
		return "sum"
	case AggAvg:
		return "avg"
	case AggMin:
		return "min"
	case AggMax:
		return "max"
	case AggP50:
		return "p50"
	case AggP90:
		return "p90"
	case AggP95:
		return "p95"
	case AggP99:
		return "p99"
	default:
		return "count"
	}
}

// AggregateStage is count, rate, or a field aggregation, optionally grouped.
type AggregateStage struct {
	Func   AggFunc
	Field  string
	Window time.Duration
	By     []string
}

func (*AggregateStage) stageNode() {}

// String returns the aggregate stage.
func (s *AggregateStage) String() string {
	if s == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString(s.Func.String())
	switch s.Func {
	case AggRate:
		b.WriteByte('(')
		b.WriteString(formatDuration(s.Window))
		b.WriteByte(')')
	case AggSum, AggAvg, AggMin, AggMax, AggP50, AggP90, AggP95, AggP99:
		b.WriteByte('(')
		b.WriteString(s.Field)
		b.WriteByte(')')
	case AggCount:
	}
	if len(s.By) > 0 {
		b.WriteString(" by (")
		b.WriteString(strings.Join(s.By, ", "))
		b.WriteByte(')')
	}
	return b.String()
}

// SortStage orders results by an optional field.
type SortStage struct {
	Field string
	Desc  bool
}

func (*SortStage) stageNode() {}

// String returns the sort stage.
func (s *SortStage) String() string {
	if s == nil {
		return "sort"
	}
	var b strings.Builder
	b.WriteString("sort")
	if s.Field != "" {
		b.WriteByte(' ')
		b.WriteString(s.Field)
	}
	if s.Desc {
		b.WriteString(" desc")
	} else if s.Field != "" {
		b.WriteString(" asc")
	}
	return b.String()
}

// LimitStage caps the number of results.
type LimitStage struct {
	N int
}

func (*LimitStage) stageNode() {}

// String returns the limit stage.
func (s *LimitStage) String() string {
	if s == nil {
		return "limit 0"
	}
	return "limit " + strconv.Itoa(s.N)
}

// TopStage keeps the N largest groups of a label.
type TopStage struct {
	N  int
	By string
}

func (*TopStage) stageNode() {}

// String returns the top stage.
func (s *TopStage) String() string {
	if s == nil {
		return ""
	}
	return "top " + strconv.Itoa(s.N) + " by (" + s.By + ")"
}

func formatChild(expr Expr, parent BinaryOp, right bool) string {
	if expr == nil {
		return ""
	}
	s := expr.String()
	bin, ok := expr.(*BinaryExpr)
	if !ok {
		return s
	}
	if binaryPrec(bin.Op) < binaryPrec(parent) {
		return "(" + s + ")"
	}
	if right && bin.Op == parent {
		return "(" + s + ")"
	}
	return s
}

func binaryPrec(op BinaryOp) int {
	if op == OpAnd {
		return 2
	}
	return 1
}

func needsNotParen(expr Expr) bool {
	_, ok := expr.(*BinaryExpr)
	return ok
}

func quoteString(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '\\', '"':
			b.WriteByte('\\')
			b.WriteByte(c)
		case '\n':
			b.WriteString(`\n`)
		case '\t':
			b.WriteString(`\t`)
		case '\r':
			b.WriteString(`\r`)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
	return b.String()
}
