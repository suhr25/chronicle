package storage

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/suhr25/chronicle/internal/index"
	"github.com/suhr25/chronicle/internal/memtable"
	"github.com/suhr25/chronicle/internal/model"
)

// QueryLogs returns matching logs from active and frozen memtables plus
// time-overlapping blocks, ordered by timestamp. Limit is applied after merge.
func (e *Engine) QueryLogs(ctx context.Context, q LogQuery) ([]model.LogEntry, error) {
	if err := e.check(ctx); err != nil {
		return nil, err
	}
	if q.Limit < 0 {
		return nil, fmt.Errorf("%w: negative limit", ErrInvalidQuery)
	}

	if e.closed.Load() {
		return nil, ErrClosed
	}

	filter := memtable.LogFilter{
		Start:           q.Start,
		End:             q.End,
		MinSeverity:     q.MinSeverity,
		Labels:          q.Labels,
		MessageContains: q.MessageContains,
	}
	e.viewMu.RLock()
	matched := e.mem.QueryLogs(filter)
	blocks := e.snapshotBlocksLocked()
	e.viewMu.RUnlock()
	defer releaseBlocks(blocks)
	if q.Service != "" {
		matched = filterLogsByService(matched, q.Service)
	}
	for _, blk := range blocks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !timeOverlaps(blk.meta.MinTime, blk.meta.MaxTime, q.Start, q.End) {
			continue
		}
		blockLogs, err := queryBlockLogs(blk, q)
		if err != nil {
			return nil, wrapBlockErr(blk.meta.ID, err)
		}
		matched = append(matched, blockLogs...)
	}

	sort.Slice(matched, func(i, j int) bool {
		if matched[i].Timestamp != matched[j].Timestamp {
			return matched[i].Timestamp < matched[j].Timestamp
		}
		if matched[i].Body != matched[j].Body {
			return matched[i].Body < matched[j].Body
		}
		return matched[i].Fingerprint() < matched[j].Fingerprint()
	})
	if q.Limit > 0 && len(matched) > q.Limit {
		matched = matched[:q.Limit]
	}
	return cloneLogs(matched), nil
}

// QuerySpans returns matching spans from active and frozen memtables plus
// time-overlapping blocks, ordered by start time. Limit is applied after merge.
func (e *Engine) QuerySpans(ctx context.Context, q SpanQuery) ([]model.Span, error) {
	if err := e.check(ctx); err != nil {
		return nil, err
	}
	if q.Limit < 0 {
		return nil, fmt.Errorf("%w: negative limit", ErrInvalidQuery)
	}

	if e.closed.Load() {
		return nil, ErrClosed
	}

	filter := memtable.SpanFilter{
		Start:       q.Start,
		End:         q.End,
		TraceID:     q.TraceID,
		Service:     q.Service,
		Operation:   q.Operation,
		MinDuration: q.MinDuration,
		StatusCode:  q.StatusCode,
	}
	e.viewMu.RLock()
	matched := e.mem.QuerySpans(filter)
	blocks := e.snapshotBlocksLocked()
	e.viewMu.RUnlock()
	defer releaseBlocks(blocks)
	for _, blk := range blocks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !timeOverlaps(blk.meta.MinTime, blk.meta.MaxTime, q.Start, q.End) {
			continue
		}
		blockSpans, err := queryBlockSpans(blk, q)
		if err != nil {
			return nil, wrapBlockErr(blk.meta.ID, err)
		}
		matched = append(matched, blockSpans...)
	}

	sort.Slice(matched, func(i, j int) bool {
		if matched[i].StartTime != matched[j].StartTime {
			return matched[i].StartTime < matched[j].StartTime
		}
		if cmp := compareTraceID(matched[i].TraceID, matched[j].TraceID); cmp != 0 {
			return cmp < 0
		}
		return compareSpanID(matched[i].SpanID, matched[j].SpanID) < 0
	})
	if q.Limit > 0 && len(matched) > q.Limit {
		matched = matched[:q.Limit]
	}
	return cloneSpans(matched), nil
}

// GetTrace returns every span for traceID from memtables and on-disk blocks.
func (e *Engine) GetTrace(ctx context.Context, traceID model.TraceID) ([]model.Span, error) {
	if err := e.check(ctx); err != nil {
		return nil, err
	}
	if traceID.IsZero() {
		return nil, fmt.Errorf("%w: zero trace id", ErrInvalidQuery)
	}

	if e.closed.Load() {
		return nil, ErrClosed
	}

	e.viewMu.RLock()
	matched := e.mem.GetTrace(traceID)
	blocks := e.snapshotBlocksLocked()
	e.viewMu.RUnlock()
	defer releaseBlocks(blocks)
	seen := make(map[model.SpanID]struct{}, len(matched))
	for _, span := range matched {
		seen[span.SpanID] = struct{}{}
	}
	for _, blk := range blocks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		spans, err := blk.reader.GetTrace(traceID)
		if err != nil {
			return nil, wrapBlockErr(blk.meta.ID, err)
		}
		for _, span := range spans {
			if _, ok := seen[span.SpanID]; ok {
				continue
			}
			seen[span.SpanID] = struct{}{}
			matched = append(matched, span)
		}
	}

	sort.Slice(matched, func(i, j int) bool {
		if matched[i].StartTime != matched[j].StartTime {
			return matched[i].StartTime < matched[j].StartTime
		}
		return compareSpanID(matched[i].SpanID, matched[j].SpanID) < 0
	})
	return cloneSpans(matched), nil
}

func queryBlockLogs(blk *liveBlock, q LogQuery) ([]*model.LogEntry, error) {
	candidates, useIndex := logIndexCandidates(blk.logsIdx, q)
	if useIndex && len(candidates) == 0 {
		return nil, nil
	}
	want := candidateSet(candidates, useIndex)

	var logs []*model.LogEntry
	if !useIndex {
		err := blk.reader.ReadLogs(q.Start, q.End, func(entry *model.LogEntry) (bool, error) {
			if matchLog(entry, q) {
				logs = append(logs, entry)
			}
			return true, nil
		})
		return logs, err
	}

	var docID uint32
	err := blk.reader.ReadLogs(0, 0, func(entry *model.LogEntry) (bool, error) {
		id := docID
		docID++
		if _, ok := want[id]; !ok {
			return true, nil
		}
		if matchLog(entry, q) {
			logs = append(logs, entry)
		}
		return true, nil
	})
	return logs, err
}

func queryBlockSpans(blk *liveBlock, q SpanQuery) ([]*model.Span, error) {
	candidates, useIndex := spanIndexCandidates(blk.spansIdx, q)
	if useIndex && len(candidates) == 0 {
		return nil, nil
	}
	want := candidateSet(candidates, useIndex)

	var spans []*model.Span
	if !useIndex {
		err := blk.reader.ReadSpans(q.Start, q.End, func(span *model.Span) (bool, error) {
			if matchSpan(span, q) {
				spans = append(spans, span)
			}
			return true, nil
		})
		return spans, err
	}

	var docID uint32
	err := blk.reader.ReadSpans(0, 0, func(span *model.Span) (bool, error) {
		id := docID
		docID++
		if _, ok := want[id]; !ok {
			return true, nil
		}
		if matchSpan(span, q) {
			spans = append(spans, span)
		}
		return true, nil
	})
	return spans, err
}

func logIndexCandidates(idx *index.Index, q LogQuery) ([]uint32, bool) {
	if idx == nil {
		return nil, false
	}
	var matchers []index.LabelMatcher
	if q.Service != "" {
		matchers = append(matchers, index.LabelMatcher{Type: index.MatchEqual, Key: "service", Value: q.Service})
	}
	for _, lab := range q.Labels {
		matchers = append(matchers, index.LabelMatcher{Type: index.MatchEqual, Key: lab.Key, Value: lab.Value})
	}
	if len(matchers) == 0 && q.MinSeverity == nil {
		return nil, false
	}
	ids := idx.Match(matchers, nil)
	if q.MinSeverity != nil {
		ids = index.Intersect(ids, severityCandidates(idx, *q.MinSeverity))
	}
	return ids, true
}

func spanIndexCandidates(idx *index.Index, q SpanQuery) ([]uint32, bool) {
	if idx == nil {
		return nil, false
	}
	var matchers []index.LabelMatcher
	if q.Service != "" {
		matchers = append(matchers, index.LabelMatcher{Type: index.MatchEqual, Key: "service", Value: q.Service})
	}
	if q.Operation != "" {
		matchers = append(matchers, index.LabelMatcher{Type: index.MatchEqual, Key: "operation", Value: q.Operation})
	}
	if !q.TraceID.IsZero() {
		matchers = append(matchers, index.LabelMatcher{Type: index.MatchEqual, Key: "trace_id", Value: q.TraceID.String()})
	}
	if q.StatusCode != nil {
		matchers = append(matchers, index.LabelMatcher{Type: index.MatchEqual, Key: "status", Value: q.StatusCode.String()})
	}
	if len(matchers) == 0 {
		return nil, false
	}
	return idx.Match(matchers, nil), true
}

func severityCandidates(idx *index.Index, minSev model.Severity) []uint32 {
	var acc []uint32
	for sev := minSev; sev <= model.SeverityFatal; sev++ {
		acc = index.Union(acc, idx.LookupLabel("severity", sev.String()))
	}
	return acc
}

func candidateSet(ids []uint32, use bool) map[uint32]struct{} {
	if !use {
		return nil
	}
	out := make(map[uint32]struct{}, len(ids))
	for _, id := range ids {
		out[id] = struct{}{}
	}
	return out
}

func filterLogsByService(logs []*model.LogEntry, service string) []*model.LogEntry {
	if len(logs) == 0 {
		return logs
	}
	out := logs[:0]
	for _, entry := range logs {
		if entry.Service == service {
			out = append(out, entry)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func matchLog(e *model.LogEntry, q LogQuery) bool {
	if q.Start > 0 && e.Timestamp < q.Start {
		return false
	}
	if q.End > 0 && e.Timestamp > q.End {
		return false
	}
	if q.MinSeverity != nil && e.Severity < *q.MinSeverity {
		return false
	}
	if q.Service != "" && e.Service != q.Service {
		return false
	}
	if q.MessageContains != "" && !strings.Contains(e.Body, q.MessageContains) {
		return false
	}
	for _, lab := range q.Labels {
		got, ok := e.Labels.Get(lab.Key)
		if !ok || got != lab.Value {
			return false
		}
	}
	return true
}

func matchSpan(s *model.Span, q SpanQuery) bool {
	if q.Start > 0 && s.StartTime < q.Start {
		return false
	}
	if q.End > 0 && s.StartTime > q.End {
		return false
	}
	if !q.TraceID.IsZero() && s.TraceID != q.TraceID {
		return false
	}
	if q.Service != "" && s.Service != q.Service {
		return false
	}
	if q.Operation != "" && s.Name != q.Operation {
		return false
	}
	if q.MinDuration > 0 && s.DurationNanos() < q.MinDuration {
		return false
	}
	if q.StatusCode != nil && s.StatusCode != *q.StatusCode {
		return false
	}
	return true
}

func compareTraceID(a, b model.TraceID) int {
	for i := 0; i < len(a); i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}

func compareSpanID(a, b model.SpanID) int {
	for i := 0; i < len(a); i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}
