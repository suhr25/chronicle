package compaction

import "errors"

// Sentinel errors returned by compaction planning and merge operations.
var (
	// ErrInvalidConfig is returned when Config fails validation.
	ErrInvalidConfig = errors.New("invalid compaction config")
	// ErrInvalidGroup is returned when a compaction group is empty or malformed.
	ErrInvalidGroup = errors.New("invalid compaction group")
	// ErrEmptyResult is returned when a merge produces no logs and no spans.
	ErrEmptyResult = errors.New("empty compaction result")
)
