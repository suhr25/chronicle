package block

import "errors"

// Sentinel errors returned by block writers and readers.
var (
	// ErrInvalidBlock is returned when a block identifier, directory layout, or
	// caller argument is malformed.
	ErrInvalidBlock = errors.New("invalid block")
	// ErrCorruptBlock is returned when a block file fails magic, version, or
	// checksum validation.
	ErrCorruptBlock = errors.New("corrupt block")
	// ErrBlockNotFound is returned when a requested block directory does not exist.
	ErrBlockNotFound = errors.New("block not found")
	// ErrEmptyBlock is returned when WriteBlock is called with no logs and no spans.
	ErrEmptyBlock = errors.New("empty block")
)
