package loadgen

import "errors"

// Sentinel errors returned by configuration and export helpers.
var (
	// ErrInvalidConfig is returned when Config fails validation.
	ErrInvalidConfig = errors.New("invalid loadgen config")
	// ErrInvalidProtocol is returned when Protocol is not a supported transport.
	ErrInvalidProtocol = errors.New("invalid loadgen protocol")
	// ErrExportFailed is returned when a target rejects or cannot accept a batch.
	ErrExportFailed = errors.New("loadgen export failed")
)
