package model

import (
	"fmt"
	"strings"
)

// SpanEvent is a timestamped annotation on a span.
type SpanEvent struct {
	Timestamp  int64
	Name       string
	Attributes map[string]string
}

// Span is a single operation in a distributed trace.
type Span struct {
	TraceID       TraceID
	SpanID        SpanID
	ParentSpanID  SpanID
	Name          string
	Service       string
	Kind          SpanKind
	StartTime     int64
	EndTime       int64
	StatusCode    SpanStatusCode
	StatusMessage string
	Labels        Labels
	Attributes    map[string]string
	Events        []SpanEvent
}

// DurationNanos returns EndTime-StartTime. The result is negative when the
// time range is inverted.
func (s Span) DurationNanos() int64 {
	return s.EndTime - s.StartTime
}

// IsRoot reports whether s has no parent span.
func (s Span) IsRoot() bool {
	return s.ParentSpanID.IsZero()
}

// Validate checks that s is internally consistent.
func (s Span) Validate() error {
	if s.TraceID.IsZero() {
		return ErrInvalidTraceID
	}
	if s.SpanID.IsZero() {
		return ErrInvalidSpanID
	}
	if strings.TrimSpace(s.Service) == "" {
		return ErrEmptyService
	}
	if strings.TrimSpace(s.Name) == "" {
		return ErrEmptySpanName
	}
	if s.StartTime <= 0 {
		return fmt.Errorf("%w: start time", ErrInvalidTimestamp)
	}
	if s.EndTime < s.StartTime {
		return ErrInvalidTimeRange
	}
	if !s.Kind.Valid() {
		return fmt.Errorf("%w: %d", ErrInvalidSpanKind, s.Kind)
	}
	if !s.StatusCode.Valid() {
		return fmt.Errorf("%w: %d", ErrInvalidSpanStatus, s.StatusCode)
	}
	if err := s.Labels.Validate(); err != nil {
		return err
	}
	for i, ev := range s.Events {
		if strings.TrimSpace(ev.Name) == "" {
			return fmt.Errorf("%w: event %d", ErrInvalidSpanEvent, i)
		}
		if ev.Timestamp < 0 {
			return fmt.Errorf("%w: event %d timestamp", ErrInvalidTimestamp, i)
		}
	}
	return nil
}

// Fingerprint returns a deterministic 64-bit hash of s.
func (s Span) Fingerprint() uint64 {
	h := uint64(fnvOffset64)
	h = fnvWriteBytes(h, s.TraceID[:])
	h = fnvWriteBytes(h, s.SpanID[:])
	h = fnvWriteBytes(h, s.ParentSpanID[:])
	h = fnvWriteString(h, s.Name)
	h = fnvWriteByte(h, 0)
	h = fnvWriteString(h, s.Service)
	h = fnvWriteByte(h, 0)
	h = fnvWriteByte(h, byte(s.Kind))
	h = fnvWriteUint64(h, uint64(s.StartTime))
	h = fnvWriteUint64(h, uint64(s.EndTime))
	h = fnvWriteByte(h, byte(s.StatusCode))
	h = fnvWriteString(h, s.StatusMessage)
	h = fnvWriteByte(h, 0)
	h = fnvWriteUint64(h, s.Labels.Fingerprint())
	for _, key := range sortedMapKeys(s.Attributes) {
		h = fnvWriteString(h, key)
		h = fnvWriteByte(h, 0)
		h = fnvWriteString(h, s.Attributes[key])
		h = fnvWriteByte(h, 0)
	}
	for _, ev := range s.Events {
		h = fnvWriteUint64(h, uint64(ev.Timestamp))
		h = fnvWriteString(h, ev.Name)
		h = fnvWriteByte(h, 0)
		for _, key := range sortedMapKeys(ev.Attributes) {
			h = fnvWriteString(h, key)
			h = fnvWriteByte(h, 0)
			h = fnvWriteString(h, ev.Attributes[key])
			h = fnvWriteByte(h, 0)
		}
	}
	return h
}

// Clone returns a deep copy of s.
func (s Span) Clone() Span {
	out := s
	out.Labels = s.Labels.Clone()
	out.Attributes = cloneStringMap(s.Attributes)
	if s.Events != nil {
		out.Events = make([]SpanEvent, len(s.Events))
		for i, ev := range s.Events {
			out.Events[i] = SpanEvent{
				Timestamp:  ev.Timestamp,
				Name:       ev.Name,
				Attributes: cloneStringMap(ev.Attributes),
			}
		}
	}
	return out
}
