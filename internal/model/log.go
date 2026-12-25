package model

import (
	"fmt"
	"strings"
)

// LogEntry is a single structured log record.
type LogEntry struct {
	Timestamp         int64
	ObservedTimestamp int64
	Severity          Severity
	Service           string
	Body              string
	TraceID           TraceID
	SpanID            SpanID
	Labels            Labels
	Attributes        map[string]string
}

// Validate checks that e is internally consistent.
func (e LogEntry) Validate() error {
	if strings.TrimSpace(e.Service) == "" {
		return ErrEmptyService
	}
	if e.Timestamp <= 0 {
		return fmt.Errorf("%w: timestamp", ErrInvalidTimestamp)
	}
	if e.ObservedTimestamp < 0 {
		return fmt.Errorf("%w: observed timestamp", ErrInvalidTimestamp)
	}
	if !e.Severity.Valid() {
		return fmt.Errorf("%w: %d", ErrInvalidSeverity, e.Severity)
	}
	if err := e.Labels.Validate(); err != nil {
		return err
	}
	if !e.SpanID.IsZero() && e.TraceID.IsZero() {
		return ErrMismatchedTraceContext
	}
	return nil
}

// Fingerprint returns a deterministic 64-bit hash of the identifying fields
// of e. Attribute maps are hashed in sorted key order.
func (e LogEntry) Fingerprint() uint64 {
	h := uint64(fnvOffset64)
	h = fnvWriteUint64(h, uint64(e.Timestamp))
	h = fnvWriteUint64(h, uint64(e.ObservedTimestamp))
	h = fnvWriteByte(h, byte(e.Severity))
	h = fnvWriteString(h, e.Service)
	h = fnvWriteByte(h, 0)
	h = fnvWriteString(h, e.Body)
	h = fnvWriteByte(h, 0)
	h = fnvWriteBytes(h, e.TraceID[:])
	h = fnvWriteBytes(h, e.SpanID[:])
	h = fnvWriteUint64(h, e.Labels.Fingerprint())
	for _, key := range sortedMapKeys(e.Attributes) {
		h = fnvWriteString(h, key)
		h = fnvWriteByte(h, 0)
		h = fnvWriteString(h, e.Attributes[key])
		h = fnvWriteByte(h, 0)
	}
	return h
}

// Clone returns a deep copy of e.
func (e LogEntry) Clone() LogEntry {
	out := e
	out.Labels = e.Labels.Clone()
	out.Attributes = cloneStringMap(e.Attributes)
	return out
}
