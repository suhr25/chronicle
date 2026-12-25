package storage

import "errors"

// Sentinel errors returned by the storage engine.
var (
	// ErrClosed is returned when an operation is attempted on a closed Engine.
	ErrClosed = errors.New("storage closed")
	// ErrInvalidConfig is returned when Config fails validation.
	ErrInvalidConfig = errors.New("invalid storage config")
	// ErrInvalidRecord is returned when a log entry or span fails validation.
	ErrInvalidRecord = errors.New("invalid record")
	// ErrInvalidQuery is returned when a query argument is malformed.
	ErrInvalidQuery = errors.New("invalid query")
)
