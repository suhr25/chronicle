package query

import (
	"time"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/index"
	"github.com/suhr25/chronicle/internal/model"
)

const (
	// DefaultResultLimit is applied when a request and query omit limit.
	DefaultResultLimit = 1000
	// MaxResultLimit is the hard cap applied to every result set.
	MaxResultLimit = 10000
)

// Request is a single query execution.
// Start and End are Unix nanoseconds. A zero bound leaves that side open.
// Target overrides an automatic CQL target. Limit is the default row cap when
// the query pipeline does not include a limit stage.
type Request struct {
	Query  string
	Start  int64
	End    int64
	Target cql.Target
	Limit  int
}

// Result is the outcome of Execute.
// Exactly one of Logs, Spans, or Aggregates is populated for a successful
// query, matching the resolved target and pipeline.
type Result struct {
	Logs       []model.LogEntry
	Spans      []model.Span
	Aggregates []AggregateRow
	Stats      Stats
}

// AggregateRow is one grouped aggregation result.
type AggregateRow struct {
	Labels model.Labels
	Value  float64
	Count  int64
}

// Stats records execution cost and pruning effectiveness.
type Stats struct {
	Duration      time.Duration
	BlocksTotal   int
	BlocksScanned int
	BlocksPruned  int
	RowsScanned   int
	RowsMatched   int
	Truncated     bool
}

// Plan is a compiled query ready for execution.
type Plan struct {
	Query        *cql.Query
	Target       cql.Target
	Start        int64
	End          int64
	DefaultLimit int
	MaxLimit     int
	Filter       cql.Expr
	Pipeline     []cql.Stage
	Pushdown     Pushdown
}

// Pushdown holds predicates that storage can apply before AST evaluation.
type Pushdown struct {
	Matchers     []index.LabelMatcher
	Tokens       []string
	TextContains string
	MinSeverity  *model.Severity
	MinDuration  int64
	Service      string
}
