package query

import "errors"

// Sentinel errors returned by the query engine.
var (
	// ErrInvalidRequest is returned when a query request is malformed.
	ErrInvalidRequest = errors.New("invalid query request")
	// ErrNilEngine is returned when Execute is called on a nil Engine.
	ErrNilEngine = errors.New("query engine is nil")
	// ErrUnsupportedStage is returned when a pipeline stage cannot run on the
	// current result shape.
	ErrUnsupportedStage = errors.New("unsupported pipeline stage")
)
