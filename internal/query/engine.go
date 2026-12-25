package query

import (
	"context"
	"fmt"
	"time"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
)

// Engine executes CQL queries against a storage.Engine.
type Engine struct {
	store   *storage.Engine
	planner *Planner
}

// Options configures Engine limits.
type Options struct {
	DefaultLimit int
}

// New returns a query Engine that reads from store.
func New(store *storage.Engine, opts Options) *Engine {
	return &Engine{
		store:   store,
		planner: NewPlanner(opts.DefaultLimit),
	}
}

// Execute parses req.Query and runs it against storage.
func (e *Engine) Execute(ctx context.Context, req Request) (*Result, error) {
	if e == nil || e.store == nil {
		return nil, ErrNilEngine
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.Limit < 0 {
		return nil, fmt.Errorf("%w: negative limit", ErrInvalidRequest)
	}

	parsed, err := cql.Parse(req.Query)
	if err != nil {
		return nil, err
	}
	plan, err := e.planner.Plan(parsed, req.Start, req.End, req.Target, req.Limit)
	if err != nil {
		return nil, err
	}
	return e.executePlan(ctx, plan)
}

func (e *Engine) executePlan(ctx context.Context, plan *Plan) (*Result, error) {
	started := time.Now()
	scan := storage.ScanQuery{
		Start:        plan.Start,
		End:          plan.End,
		Matchers:     plan.Pushdown.Matchers,
		Tokens:       plan.Pushdown.Tokens,
		TextContains: plan.Pushdown.TextContains,
		MinSeverity:  plan.Pushdown.MinSeverity,
		MinDuration:  plan.Pushdown.MinDuration,
	}

	result := &Result{}
	switch plan.Target {
	case cql.TargetLogs:
		candidates, stats, err := e.store.ScanLogs(ctx, scan)
		if err != nil {
			return nil, err
		}
		matched := make([]model.LogEntry, 0, len(candidates))
		for i := range candidates {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			if MatchLog(&candidates[i], plan.Filter) {
				matched = append(matched, candidates[i])
			}
		}
		sortMatchedLogs(matched)
		piped, err := applyPipeline(plan, matched, nil)
		if err != nil {
			return nil, err
		}
		result.Logs = piped.logs
		result.Aggregates = piped.aggregates
		result.Stats = statsFromScan(stats, started, len(candidates), len(matched), piped.truncated)
	case cql.TargetSpans:
		candidates, stats, err := e.store.ScanSpans(ctx, scan)
		if err != nil {
			return nil, err
		}
		matched := make([]model.Span, 0, len(candidates))
		for i := range candidates {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			if MatchSpan(&candidates[i], plan.Filter) {
				matched = append(matched, candidates[i])
			}
		}
		sortMatchedSpans(matched)
		piped, err := applyPipeline(plan, nil, matched)
		if err != nil {
			return nil, err
		}
		result.Spans = piped.spans
		result.Aggregates = piped.aggregates
		result.Stats = statsFromScan(stats, started, len(candidates), len(matched), piped.truncated)
	case cql.TargetAuto:
		return nil, fmt.Errorf("%w: unresolved target", ErrInvalidRequest)
	default:
		return nil, fmt.Errorf("%w: unresolved target", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func statsFromScan(scan storage.ScanStats, started time.Time, scanned, matched int, truncated bool) Stats {
	rowsScanned := scan.RowsScanned
	if rowsScanned == 0 {
		rowsScanned = scanned
	}
	return Stats{
		Duration:      time.Since(started),
		BlocksTotal:   scan.BlocksTotal,
		BlocksScanned: scan.BlocksScanned,
		BlocksPruned:  scan.BlocksPruned,
		RowsScanned:   rowsScanned,
		RowsMatched:   matched,
		Truncated:     truncated,
	}
}
