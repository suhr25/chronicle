package memtable

import (
	"strings"

	"github.com/suhr25/chronicle/internal/model"
)

// LogFilter selects log entries from a Table or Snapshot.
// A zero Start or End leaves that bound open. Limit 0 returns every match.
type LogFilter struct {
	Start           int64
	End             int64
	MinSeverity     *model.Severity
	Labels          model.Labels
	MessageContains string
	Limit           int
}

// SpanFilter selects spans from a Table or Snapshot.
// A zero Start or End leaves that bound open. A zero TraceID matches any
// trace. Limit 0 returns every match.
type SpanFilter struct {
	Start       int64
	End         int64
	TraceID     model.TraceID
	Service     string
	Operation   string
	MinDuration int64
	StatusCode  *model.SpanStatusCode
	Limit       int
}

func inTimeRange(ts, start, end int64) bool {
	if start > 0 && ts < start {
		return false
	}
	if end > 0 && ts > end {
		return false
	}
	return true
}

func matchLog(e *model.LogEntry, f LogFilter) bool {
	if !inTimeRange(e.Timestamp, f.Start, f.End) {
		return false
	}
	if f.MinSeverity != nil && e.Severity < *f.MinSeverity {
		return false
	}
	if f.MessageContains != "" && !strings.Contains(e.Body, f.MessageContains) {
		return false
	}
	for _, lab := range f.Labels {
		got, ok := e.Labels.Get(lab.Key)
		if !ok || got != lab.Value {
			return false
		}
	}
	return true
}

func matchSpan(s *model.Span, f SpanFilter) bool {
	if !inTimeRange(s.StartTime, f.Start, f.End) {
		return false
	}
	if !f.TraceID.IsZero() && s.TraceID != f.TraceID {
		return false
	}
	if f.Service != "" && s.Service != f.Service {
		return false
	}
	if f.Operation != "" && s.Name != f.Operation {
		return false
	}
	if f.MinDuration > 0 && s.DurationNanos() < f.MinDuration {
		return false
	}
	if f.StatusCode != nil && s.StatusCode != *f.StatusCode {
		return false
	}
	return true
}

func cloneLogPtrs(src []storedLog, limit int) []*model.LogEntry {
	if limit > 0 && len(src) > limit {
		src = src[:limit]
	}
	if len(src) == 0 {
		return nil
	}
	out := make([]*model.LogEntry, len(src))
	for i := range src {
		cloned := src[i].entry.Clone()
		out[i] = &cloned
	}
	return out
}

func cloneSpanPtrs(src []storedSpan, limit int) []*model.Span {
	if limit > 0 && len(src) > limit {
		src = src[:limit]
	}
	if len(src) == 0 {
		return nil
	}
	out := make([]*model.Span, len(src))
	for i := range src {
		cloned := src[i].span.Clone()
		out[i] = &cloned
	}
	return out
}
