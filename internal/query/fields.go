package query

import (
	"strconv"
	"strings"

	"github.com/suhr25/chronicle/internal/model"
)

type fieldValue struct {
	raw     string
	present bool
	num     float64
	hasNum  bool
}

func logField(entry *model.LogEntry, key string) fieldValue {
	if entry == nil {
		return fieldValue{}
	}
	switch strings.ToLower(key) {
	case "service":
		return stringField(entry.Service)
	case "severity":
		return fieldValue{raw: entry.Severity.String(), present: true, num: float64(entry.Severity), hasNum: true}
	case "body":
		return stringField(entry.Body)
	case "trace_id":
		if entry.TraceID.IsZero() {
			return fieldValue{}
		}
		return stringField(entry.TraceID.String())
	case "span_id":
		if entry.SpanID.IsZero() {
			return fieldValue{}
		}
		return stringField(entry.SpanID.String())
	case "timestamp":
		return numericField(float64(entry.Timestamp), strconv.FormatInt(entry.Timestamp, 10))
	case "observed_timestamp":
		if entry.ObservedTimestamp == 0 {
			return fieldValue{}
		}
		return numericField(float64(entry.ObservedTimestamp), strconv.FormatInt(entry.ObservedTimestamp, 10))
	case "parent_span_id", "name", "kind", "status", "duration":
		return lookupLabelOrAttr(entry.Labels, entry.Attributes, key)
	}
	return lookupLabelOrAttr(entry.Labels, entry.Attributes, key)
}

func spanField(span *model.Span, key string) fieldValue {
	if span == nil {
		return fieldValue{}
	}
	switch strings.ToLower(key) {
	case "service":
		return stringField(span.Service)
	case "name", "operation":
		return stringField(span.Name)
	case "kind":
		return fieldValue{raw: span.Kind.String(), present: true, num: float64(span.Kind), hasNum: true}
	case "status":
		return fieldValue{raw: span.StatusCode.String(), present: true, num: float64(span.StatusCode), hasNum: true}
	case "duration":
		d := span.DurationNanos()
		return numericField(float64(d), strconv.FormatInt(d, 10))
	case "trace_id":
		if span.TraceID.IsZero() {
			return fieldValue{}
		}
		return stringField(span.TraceID.String())
	case "span_id":
		if span.SpanID.IsZero() {
			return fieldValue{}
		}
		return stringField(span.SpanID.String())
	case "parent_span_id":
		if span.ParentSpanID.IsZero() {
			return fieldValue{}
		}
		return stringField(span.ParentSpanID.String())
	case "severity", "body":
		return lookupLabelOrAttr(span.Labels, span.Attributes, key)
	case "start_time", "timestamp":
		return numericField(float64(span.StartTime), strconv.FormatInt(span.StartTime, 10))
	case "end_time":
		return numericField(float64(span.EndTime), strconv.FormatInt(span.EndTime, 10))
	}
	return lookupLabelOrAttr(span.Labels, span.Attributes, key)
}

func lookupLabelOrAttr(labels model.Labels, attrs map[string]string, key string) fieldValue {
	if v, ok := labels.Get(key); ok {
		return parseMaybeNumber(v)
	}
	if attrs != nil {
		if v, ok := attrs[key]; ok {
			return parseMaybeNumber(v)
		}
	}
	return fieldValue{}
}

func stringField(v string) fieldValue {
	if v == "" {
		return fieldValue{}
	}
	return parseMaybeNumber(v)
}

func numericField(n float64, raw string) fieldValue {
	return fieldValue{raw: raw, present: true, num: n, hasNum: true}
}

func parseMaybeNumber(v string) fieldValue {
	fv := fieldValue{raw: v, present: true}
	if n, err := strconv.ParseFloat(v, 64); err == nil {
		fv.num = n
		fv.hasNum = true
	}
	return fv
}

func logSearchText(entry *model.LogEntry) string {
	if entry == nil {
		return ""
	}
	return entry.Body
}

func spanSearchText(span *model.Span) string {
	if span == nil {
		return ""
	}
	return span.Name + " " + span.StatusMessage
}

func logHasField(entry *model.LogEntry, key string) bool {
	return logField(entry, key).present
}

func spanHasField(span *model.Span, key string) bool {
	return spanField(span, key).present
}
