package memtable

import (
	"sort"

	"github.com/suhr25/chronicle/internal/model"
)

type snapshotShard struct {
	traces map[model.TraceID][]int
}

// Snapshot is an immutable, sorted view of a frozen Table.
type Snapshot struct {
	// ID is the identifier of the table that produced this snapshot.
	ID uint64
	// MinTime is the smallest record timestamp, or 0 when empty.
	MinTime int64
	// MaxTime is the largest record timestamp, or 0 when empty.
	MaxTime int64
	// MinLSN is the smallest stored LSN, or 0 when empty.
	MinLSN uint64
	// MaxLSN is the largest stored LSN, or 0 when empty.
	MaxLSN uint64
	// Bytes is the approximate memory footprint of stored records.
	Bytes int64
	// LogCount is the number of stored log entries.
	LogCount int64
	// SpanCount is the number of stored spans.
	SpanCount int64

	mask   uint64
	logs   []storedLog
	spans  []storedSpan
	shards []snapshotShard
}

// Logs returns cloned log entries in timestamp, LSN order.
func (s *Snapshot) Logs() []*model.LogEntry {
	if s == nil {
		return nil
	}
	return cloneLogPtrs(s.logs, 0)
}

// Spans returns cloned spans in start time, TraceID order.
func (s *Snapshot) Spans() []*model.Span {
	if s == nil {
		return nil
	}
	return cloneSpanPtrs(s.spans, 0)
}

// QueryLogs returns cloned log entries matching filter, ordered by timestamp then LSN.
func (s *Snapshot) QueryLogs(filter LogFilter) []*model.LogEntry {
	if s == nil {
		return nil
	}
	matched := make([]storedLog, 0)
	for i := range s.logs {
		if matchLog(&s.logs[i].entry, filter) {
			matched = append(matched, s.logs[i])
			if filter.Limit > 0 && len(matched) >= filter.Limit {
				break
			}
		}
	}
	return cloneLogPtrs(matched, filter.Limit)
}

// QuerySpans returns cloned spans matching filter, ordered by start time then TraceID.
func (s *Snapshot) QuerySpans(filter SpanFilter) []*model.Span {
	if s == nil {
		return nil
	}
	matched := make([]storedSpan, 0)
	for i := range s.spans {
		if matchSpan(&s.spans[i].span, filter) {
			matched = append(matched, s.spans[i])
			if filter.Limit > 0 && len(matched) >= filter.Limit {
				break
			}
		}
	}
	return cloneSpanPtrs(matched, filter.Limit)
}

// GetTrace returns cloned spans for traceID, ordered by start time then SpanID.
func (s *Snapshot) GetTrace(traceID model.TraceID) []*model.Span {
	if s == nil || traceID.IsZero() {
		return nil
	}
	idx := spanShardIndex(traceID, s.mask)
	if idx < 0 || idx >= len(s.shards) {
		return nil
	}
	positions := s.shards[idx].traces[traceID]
	if len(positions) == 0 {
		return nil
	}
	out := make([]*model.Span, 0, len(positions))
	for _, pos := range positions {
		cloned := s.spans[pos].span.Clone()
		out = append(out, &cloned)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].StartTime != out[j].StartTime {
			return out[i].StartTime < out[j].StartTime
		}
		return compareSpanID(out[i].SpanID, out[j].SpanID) < 0
	})
	return out
}
