package otlp

import "errors"

// Sentinel errors returned by OTLP translation and receivers.
var (
	// ErrInvalidPayload is returned when an OTLP request cannot be decoded
	// or translated into valid Chronicle records.
	ErrInvalidPayload = errors.New("invalid otlp payload")
	// ErrTooLarge is returned when a request body exceeds the configured cap.
	ErrTooLarge = errors.New("otlp request body too large")
	// ErrUnsupportedEncoding is returned for unknown Content-Encoding values.
	ErrUnsupportedEncoding = errors.New("unsupported otlp content encoding")
	// ErrUnsupportedMediaType is returned for unknown Content-Type values.
	ErrUnsupportedMediaType = errors.New("unsupported otlp content type")
)
