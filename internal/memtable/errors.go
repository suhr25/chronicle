package memtable

import "errors"

// Sentinel errors returned by the in-memory write buffer.
var (
	// ErrTableFrozen is returned when a write is attempted on a sealed table.
	ErrTableFrozen = errors.New("memtable frozen")
	// ErrInvalidOptions is returned when memtable options fail validation.
	ErrInvalidOptions = errors.New("invalid memtable options")
	// ErrNilRecord is returned when a nil log entry or span is inserted.
	ErrNilRecord = errors.New("nil record")
)
