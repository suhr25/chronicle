package ingest

import "errors"

// Sentinel errors returned by the ingest pipeline.
var (
	// ErrClosed is returned when ingest is attempted after Close.
	ErrClosed = errors.New("ingest closed")
	// ErrInvalidConfig is returned when Config fails validation.
	ErrInvalidConfig = errors.New("invalid ingest config")
	// ErrTooLarge is returned when a request body exceeds MaxBodyBytes.
	ErrTooLarge = errors.New("request body too large")
	// ErrUnsupportedEncoding is returned for unknown Content-Encoding values.
	ErrUnsupportedEncoding = errors.New("unsupported content encoding")
	// ErrRateLimited is returned when the token bucket cannot admit a batch.
	ErrRateLimited = errors.New("ingest rate limited")
	// ErrBackpressure is returned when the bounded queue cannot admit a batch.
	ErrBackpressure = errors.New("ingest backpressure")
	// ErrInvalidPayload is returned when JSON, NDJSON, or record fields are invalid.
	ErrInvalidPayload = errors.New("invalid ingest payload")
)
