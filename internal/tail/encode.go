package tail

import (
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

type logJSON struct {
	Timestamp         string            `json:"timestamp"`
	ObservedTimestamp string            `json:"observed_timestamp,omitempty"`
	Severity          string            `json:"severity"`
	Service           string            `json:"service"`
	Body              string            `json:"body"`
	TraceID           string            `json:"trace_id,omitempty"`
	SpanID            string            `json:"span_id,omitempty"`
	Labels            map[string]string `json:"labels"`
	Attributes        map[string]string `json:"attributes,omitempty"`
}

type spanJSON struct {
	TraceID       string            `json:"trace_id"`
	SpanID        string            `json:"span_id"`
	ParentSpanID  string            `json:"parent_span_id,omitempty"`
	Name          string            `json:"name"`
	Service       string            `json:"service"`
	Kind          string            `json:"kind"`
	StartTime     string            `json:"start_time"`
	EndTime       string            `json:"end_time"`
	DurationMS    float64           `json:"duration_ms"`
	Status        string            `json:"status"`
	StatusMessage string            `json:"status_message,omitempty"`
	Labels        map[string]string `json:"labels"`
	Attributes    map[string]string `json:"attributes,omitempty"`
	Events        []spanEventJSON   `json:"events,omitempty"`
}

type spanEventJSON struct {
	Timestamp  string            `json:"timestamp"`
	Name       string            `json:"name"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

type subscriberStatsJSON struct {
	Subscribers int    `json:"subscribers"`
	Published   uint64 `json:"published"`
	Delivered   uint64 `json:"delivered"`
	Dropped     uint64 `json:"dropped"`
	SubDropped  uint64 `json:"subscriber_dropped"`
}

func encodeLog(entry model.LogEntry) logJSON {
	item := logJSON{
		Timestamp:  formatTime(entry.Timestamp),
		Severity:   entry.Severity.String(),
		Service:    entry.Service,
		Body:       entry.Body,
		Labels:     labelsMap(entry.Labels),
		Attributes: cloneMap(entry.Attributes),
	}
	if entry.ObservedTimestamp > 0 {
		item.ObservedTimestamp = formatTime(entry.ObservedTimestamp)
	}
	if !entry.TraceID.IsZero() {
		item.TraceID = entry.TraceID.String()
	}
	if !entry.SpanID.IsZero() {
		item.SpanID = entry.SpanID.String()
	}
	return item
}

func encodeSpan(span model.Span) spanJSON {
	item := spanJSON{
		TraceID:       span.TraceID.String(),
		SpanID:        span.SpanID.String(),
		Name:          span.Name,
		Service:       span.Service,
		Kind:          span.Kind.String(),
		StartTime:     formatTime(span.StartTime),
		EndTime:       formatTime(span.EndTime),
		DurationMS:    nanosToMillis(nonNegative(span.DurationNanos())),
		Status:        span.StatusCode.String(),
		StatusMessage: span.StatusMessage,
		Labels:        labelsMap(span.Labels),
		Attributes:    cloneMap(span.Attributes),
	}
	if !span.ParentSpanID.IsZero() {
		item.ParentSpanID = span.ParentSpanID.String()
	}
	if len(span.Events) > 0 {
		item.Events = make([]spanEventJSON, 0, len(span.Events))
		for _, ev := range span.Events {
			item.Events = append(item.Events, spanEventJSON{
				Timestamp:  formatTime(ev.Timestamp),
				Name:       ev.Name,
				Attributes: cloneMap(ev.Attributes),
			})
		}
	}
	return item
}

func encodeEventData(event Event) any {
	if event.Kind == KindSpan {
		return encodeSpan(event.Span)
	}
	return encodeLog(event.Log)
}

func labelsMap(labels model.Labels) map[string]string {
	out := make(map[string]string, len(labels))
	for _, lab := range labels.Canonical() {
		out[lab.Key] = lab.Value
	}
	return out
}

func cloneMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func formatTime(nanos int64) string {
	if nanos <= 0 {
		return ""
	}
	return time.Unix(0, nanos).UTC().Format(time.RFC3339Nano)
}

func nanosToMillis(nanos int64) float64 {
	return float64(nanos) / float64(time.Millisecond)
}

func nonNegative(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}
