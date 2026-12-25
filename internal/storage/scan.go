package storage

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/suhr25/chronicle/internal/index"
	"github.com/suhr25/chronicle/internal/memtable"
	"github.com/suhr25/chronicle/internal/model"
)

// ScanQuery selects candidate logs or spans after time-range pruning and
// inverted-index narrowing. Matchers must be positive equality or regex
// predicates. Tokens and TextContains further restrict full-text candidates.
// Limit is unused; callers apply result caps after full filter evaluation.
type ScanQuery struct {
	Start        int64
	End          int64
	Matchers     []index.LabelMatcher
	Tokens       []string
	TextContains string
	MinSeverity  *model.Severity
	MinDuration  int64
}

// ScanStats reports block pruning and row inspection for a scan.
type ScanStats struct {
	BlocksTotal   int
	BlocksScanned int
	BlocksPruned  int
	RowsScanned   int
}

// BlockWindowStats reports how many committed blocks overlap [start, end].
// A zero start or end leaves that bound open. The helper is read-only and
// does not inspect memtables.
func (e *Engine) BlockWindowStats(start, end int64) ScanStats {
	e.viewMu.RLock()
	defer e.viewMu.RUnlock()

	stats := ScanStats{BlocksTotal: len(e.blocks)}
	for _, blk := range e.blocks {
		if timeOverlaps(blk.meta.MinTime, blk.meta.MaxTime, start, end) {
			stats.BlocksScanned++
			continue
		}
		stats.BlocksPruned++
	}
	return stats
}

// ScanLogs returns candidate logs from memtables and time-overlapping blocks.
// Inverted indexes narrow block candidates when every matcher key is present
// in the block index. The result is unordered; callers that need a stable
// order must sort.
func (e *Engine) ScanLogs(ctx context.Context, q ScanQuery) ([]model.LogEntry, ScanStats, error) {
	if err := e.check(ctx); err != nil {
		return nil, ScanStats{}, err
	}
	if e.closed.Load() {
		return nil, ScanStats{}, ErrClosed
	}
	if err := validateScanQuery(q); err != nil {
		return nil, ScanStats{}, err
	}

	e.viewMu.RLock()
	memLogs := e.mem.QueryLogs(memtable.LogFilter{Start: q.Start, End: q.End})
	blocks := e.snapshotBlocksLocked()
	e.viewMu.RUnlock()
	defer releaseBlocks(blocks)

	stats := ScanStats{BlocksTotal: len(blocks)}
	matched := make([]*model.LogEntry, 0, len(memLogs))
	for _, entry := range memLogs {
		if err := ctxErr(ctx); err != nil {
			return nil, stats, err
		}
		stats.RowsScanned++
		if matchScanLog(entry, q) {
			matched = append(matched, entry)
		}
	}

	for _, blk := range blocks {
		if err := ctxErr(ctx); err != nil {
			return nil, stats, err
		}
		if !timeOverlaps(blk.meta.MinTime, blk.meta.MaxTime, q.Start, q.End) {
			stats.BlocksPruned++
			continue
		}
		stats.BlocksScanned++
		blockLogs, scanned, err := scanBlockLogs(blk, q)
		stats.RowsScanned += scanned
		if err != nil {
			return nil, stats, wrapBlockErr(blk.meta.ID, err)
		}
		matched = append(matched, blockLogs...)
	}
	return cloneLogs(matched), stats, nil
}

// ScanSpans returns candidate spans from memtables and time-overlapping blocks.
// Inverted indexes narrow block candidates when every matcher key is present
// in the block index. The result is unordered; callers that need a stable
// order must sort.
func (e *Engine) ScanSpans(ctx context.Context, q ScanQuery) ([]model.Span, ScanStats, error) {
	if err := e.check(ctx); err != nil {
		return nil, ScanStats{}, err
	}
	if e.closed.Load() {
		return nil, ScanStats{}, ErrClosed
	}
	if err := validateScanQuery(q); err != nil {
		return nil, ScanStats{}, err
	}

	e.viewMu.RLock()
	memSpans := e.mem.QuerySpans(memtable.SpanFilter{Start: q.Start, End: q.End})
	blocks := e.snapshotBlocksLocked()
	e.viewMu.RUnlock()
	defer releaseBlocks(blocks)

	stats := ScanStats{BlocksTotal: len(blocks)}
	matched := make([]*model.Span, 0, len(memSpans))
	for _, span := range memSpans {
		if err := ctxErr(ctx); err != nil {
			return nil, stats, err
		}
		stats.RowsScanned++
		if matchScanSpan(span, q) {
			matched = append(matched, span)
		}
	}

	for _, blk := range blocks {
		if err := ctxErr(ctx); err != nil {
			return nil, stats, err
		}
		if !timeOverlaps(blk.meta.MinTime, blk.meta.MaxTime, q.Start, q.End) {
			stats.BlocksPruned++
			continue
		}
		stats.BlocksScanned++
		blockSpans, scanned, err := scanBlockSpans(blk, q)
		stats.RowsScanned += scanned
		if err != nil {
			return nil, stats, wrapBlockErr(blk.meta.ID, err)
		}
		matched = append(matched, blockSpans...)
	}
	return cloneSpans(matched), stats, nil
}

func scanBlockLogs(blk *liveBlock, q ScanQuery) ([]*model.LogEntry, int, error) {
	candidates, useIndex := scanIndexCandidates(blk.logsIdx, q, false)
	if useIndex && len(candidates) == 0 {
		return nil, 0, nil
	}
	want := candidateSet(candidates, useIndex)

	var logs []*model.LogEntry
	scanned := 0
	if !useIndex {
		err := blk.reader.ReadLogs(q.Start, q.End, func(entry *model.LogEntry) (bool, error) {
			scanned++
			if matchScanLog(entry, q) {
				logs = append(logs, entry)
			}
			return true, nil
		})
		return logs, scanned, err
	}

	var docID uint32
	err := blk.reader.ReadLogs(0, 0, func(entry *model.LogEntry) (bool, error) {
		id := docID
		docID++
		if _, ok := want[id]; !ok {
			return true, nil
		}
		if q.Start > 0 && entry.Timestamp < q.Start {
			return true, nil
		}
		if q.End > 0 && entry.Timestamp > q.End {
			return true, nil
		}
		scanned++
		if matchScanLog(entry, q) {
			logs = append(logs, entry)
		}
		return true, nil
	})
	return logs, scanned, err
}

func scanBlockSpans(blk *liveBlock, q ScanQuery) ([]*model.Span, int, error) {
	candidates, useIndex := scanIndexCandidates(blk.spansIdx, q, true)
	if useIndex && len(candidates) == 0 {
		return nil, 0, nil
	}
	want := candidateSet(candidates, useIndex)

	var spans []*model.Span
	scanned := 0
	if !useIndex {
		err := blk.reader.ReadSpans(q.Start, q.End, func(span *model.Span) (bool, error) {
			scanned++
			if matchScanSpan(span, q) {
				spans = append(spans, span)
			}
			return true, nil
		})
		return spans, scanned, err
	}

	var docID uint32
	err := blk.reader.ReadSpans(0, 0, func(span *model.Span) (bool, error) {
		id := docID
		docID++
		if _, ok := want[id]; !ok {
			return true, nil
		}
		if q.Start > 0 && span.StartTime < q.Start {
			return true, nil
		}
		if q.End > 0 && span.StartTime > q.End {
			return true, nil
		}
		scanned++
		if matchScanSpan(span, q) {
			spans = append(spans, span)
		}
		return true, nil
	})
	return spans, scanned, err
}

func scanIndexCandidates(idx *index.Index, q ScanQuery, spans bool) ([]uint32, bool) {
	if idx == nil {
		return nil, false
	}

	var lists [][]uint32
	used := false
	for _, matcher := range q.Matchers {
		key := indexKey(matcher.Key, spans)
		if len(idx.LookupLabelValues(key)) == 0 {
			continue
		}
		lookup := matcher
		lookup.Key = key
		postings, ok := matchIndexedLabel(idx, lookup)
		if !ok {
			continue
		}
		lists = append(lists, postings)
		used = true
	}
	if q.MinSeverity != nil && !spans {
		lists = append(lists, severityCandidates(idx, *q.MinSeverity))
		used = true
	}
	if !used {
		return nil, false
	}
	return index.IntersectAll(lists...), true
}

func matchIndexedLabel(idx *index.Index, matcher index.LabelMatcher) ([]uint32, bool) {
	switch matcher.Type {
	case index.MatchEqual:
		return idx.LookupLabel(matcher.Key, matcher.Value), true
	case index.MatchRegex:
		re, err := regexp.Compile(matcher.Value)
		if err != nil {
			return nil, false
		}
		return idx.LookupLabelRegex(matcher.Key, re), true
	case index.MatchNotEqual, index.MatchNotRegex:
		return nil, false
	default:
		return nil, false
	}
}

func indexKey(key string, spans bool) string {
	switch strings.ToLower(key) {
	case "name":
		if spans {
			return "operation"
		}
	case "operation":
		if spans {
			return "operation"
		}
	}
	return key
}

func matchScanLog(entry *model.LogEntry, q ScanQuery) bool {
	if entry == nil {
		return false
	}
	if q.MinSeverity != nil && entry.Severity < *q.MinSeverity {
		return false
	}
	if q.TextContains != "" && !matchScanText(entry.Body, q.TextContains, q.Tokens) {
		return false
	}
	for _, matcher := range q.Matchers {
		got, ok := logScanValue(entry, matcher.Key)
		if !matchScanValue(got, ok, matcher) {
			return false
		}
	}
	return true
}

func matchScanSpan(span *model.Span, q ScanQuery) bool {
	if span == nil {
		return false
	}
	if q.MinDuration > 0 && span.DurationNanos() < q.MinDuration {
		return false
	}
	if q.TextContains != "" && !matchScanText(span.Name+" "+span.StatusMessage, q.TextContains, q.Tokens) {
		return false
	}
	for _, matcher := range q.Matchers {
		got, ok := spanScanValue(span, matcher.Key)
		if !matchScanValue(got, ok, matcher) {
			return false
		}
	}
	return true
}

func matchScanValue(got string, present bool, matcher index.LabelMatcher) bool {
	switch matcher.Type {
	case index.MatchEqual:
		return present && got == matcher.Value
	case index.MatchRegex:
		if !present {
			return false
		}
		re, err := regexp.Compile(matcher.Value)
		if err != nil {
			return false
		}
		return re.MatchString(got)
	case index.MatchNotEqual, index.MatchNotRegex:
		return true
	default:
		return true
	}
}

func logScanValue(entry *model.LogEntry, key string) (string, bool) {
	switch strings.ToLower(key) {
	case "service":
		return entry.Service, entry.Service != ""
	case "severity":
		return entry.Severity.String(), true
	case "body":
		return entry.Body, entry.Body != ""
	case "trace_id":
		if entry.TraceID.IsZero() {
			return "", false
		}
		return entry.TraceID.String(), true
	case "span_id":
		if entry.SpanID.IsZero() {
			return "", false
		}
		return entry.SpanID.String(), true
	}
	if v, ok := entry.Labels.Get(key); ok {
		return v, true
	}
	if entry.Attributes != nil {
		if v, ok := entry.Attributes[key]; ok {
			return v, true
		}
	}
	return "", false
}

func spanScanValue(span *model.Span, key string) (string, bool) {
	switch strings.ToLower(key) {
	case "service":
		return span.Service, span.Service != ""
	case "name", "operation":
		return span.Name, span.Name != ""
	case "kind":
		return span.Kind.String(), true
	case "status":
		return span.StatusCode.String(), true
	case "trace_id":
		if span.TraceID.IsZero() {
			return "", false
		}
		return span.TraceID.String(), true
	case "span_id":
		if span.SpanID.IsZero() {
			return "", false
		}
		return span.SpanID.String(), true
	case "parent_span_id":
		if span.ParentSpanID.IsZero() {
			return "", false
		}
		return span.ParentSpanID.String(), true
	}
	if v, ok := span.Labels.Get(key); ok {
		return v, true
	}
	if span.Attributes != nil {
		if v, ok := span.Attributes[key]; ok {
			return v, true
		}
	}
	return "", false
}

func matchScanText(text, pattern string, tokens []string) bool {
	if pattern == "" {
		return true
	}
	if strings.Contains(strings.ToLower(text), strings.ToLower(pattern)) {
		return true
	}
	needles := tokens
	if len(needles) == 0 {
		needles = index.Tokenize(pattern)
	}
	if len(needles) == 0 {
		return false
	}
	have := make(map[string]struct{})
	for _, tok := range index.Tokenize(text) {
		have[tok] = struct{}{}
	}
	for _, tok := range needles {
		if _, ok := have[strings.ToLower(tok)]; !ok {
			return false
		}
	}
	return true
}

func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

// ScanQuery validation helper used by tests and callers that want a typed error.
func validateScanQuery(q ScanQuery) error {
	if q.Start < 0 || q.End < 0 {
		return fmt.Errorf("%w: negative time bound", ErrInvalidQuery)
	}
	if q.Start > 0 && q.End > 0 && q.End < q.Start {
		return fmt.Errorf("%w: end before start", ErrInvalidQuery)
	}
	return nil
}
