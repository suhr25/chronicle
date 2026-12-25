package wal

import "errors"

// Sentinel errors returned by the write-ahead log.
var (
	// ErrWALClosed is returned when an operation is attempted on a closed WAL.
	ErrWALClosed = errors.New("wal closed")
	// ErrInvalidOptions is returned when WAL options fail validation.
	ErrInvalidOptions = errors.New("invalid wal options")
	// ErrCorruptSegmentHeader is returned when a segment header is missing,
	// truncated in a sealed segment, or fails magic, version, identity, or
	// checksum checks.
	ErrCorruptSegmentHeader = errors.New("corrupt wal segment header")
	// ErrCorruptRecord is returned when a record frame or payload is corrupt
	// in a sealed segment or in a non-tail position of the active segment.
	ErrCorruptRecord = errors.New("corrupt wal record")
)
