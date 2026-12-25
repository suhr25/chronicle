package trace

import "errors"

// Sentinel errors returned by Service.
var (
	// ErrTraceNotFound is returned when storage has no spans for a trace ID.
	ErrTraceNotFound = errors.New("trace not found")
	// ErrNilService is returned when a method is called on a nil Service or
	// a Service that was constructed without a storage engine.
	ErrNilService = errors.New("trace service is nil")
	// ErrInvalidTimeRange is returned when a query end precedes its start.
	ErrInvalidTimeRange = errors.New("invalid time range")
)
