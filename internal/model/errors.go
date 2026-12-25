package model

import "errors"

// Sentinel errors returned by parsers and validators.
var (
	// ErrInvalidTraceID is returned when a trace identifier is malformed or zero
	// in a context that requires a valid ID.
	ErrInvalidTraceID = errors.New("invalid trace id")
	// ErrInvalidSpanID is returned when a span identifier is malformed or zero
	// in a context that requires a valid ID.
	ErrInvalidSpanID = errors.New("invalid span id")
	// ErrEmptyService is returned when a log entry or span is missing a service name.
	ErrEmptyService = errors.New("empty service")
	// ErrInvalidTimeRange is returned when an end timestamp precedes a start timestamp.
	ErrInvalidTimeRange = errors.New("invalid time range")
	// ErrInvalidSeverity is returned when a severity value is outside the defined enum.
	ErrInvalidSeverity = errors.New("invalid severity")
	// ErrInvalidSpanKind is returned when a span kind value is outside the defined enum.
	ErrInvalidSpanKind = errors.New("invalid span kind")
	// ErrInvalidSpanStatus is returned when a span status code is outside the defined enum.
	ErrInvalidSpanStatus = errors.New("invalid span status")
	// ErrEmptySpanName is returned when a span is missing an operation name.
	ErrEmptySpanName = errors.New("empty span name")
	// ErrInvalidLabel is returned when a label key is empty.
	ErrInvalidLabel = errors.New("invalid label")
	// ErrInvalidTimestamp is returned when a required timestamp is missing.
	ErrInvalidTimestamp = errors.New("invalid timestamp")
	// ErrInvalidSpanEvent is returned when a span event is missing a name.
	ErrInvalidSpanEvent = errors.New("invalid span event")
	// ErrMismatchedTraceContext is returned when a span ID is set without a trace ID.
	ErrMismatchedTraceContext = errors.New("mismatched trace context")
)
