package tail

import "errors"

// Sentinel errors returned by the live-tail broker and HTTP handlers.
var (
	// ErrClosed is returned when Subscribe is called after Close.
	ErrClosed = errors.New("tail broker is closed")
	// ErrInvalidTarget is returned when a subscriber target is not logs, spans, or all.
	ErrInvalidTarget = errors.New("invalid tail target")
	// ErrInvalidFilter is returned when a CQL filter cannot be used for live tailing.
	ErrInvalidFilter = errors.New("invalid tail filter")
	// ErrPipelineUnsupported is returned when a CQL query includes pipeline stages.
	ErrPipelineUnsupported = errors.New("tail filters cannot include pipeline stages")
	// ErrTargetMismatch is returned when a CQL target conflicts with the subscriber target.
	ErrTargetMismatch = errors.New("CQL target does not match tail target")
	// ErrNilBroker is returned when a server is constructed without a broker.
	ErrNilBroker = errors.New("tail broker is nil")
)
