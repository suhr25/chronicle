package alert

import "errors"

// Sentinel errors returned by the alerting store, engine, and HTTP handlers.
var (
	// ErrNotFound is returned when a rule ID does not exist.
	ErrNotFound = errors.New("alert rule not found")
	// ErrInvalidRule is returned when a rule fails validation.
	ErrInvalidRule = errors.New("invalid alert rule")
	// ErrInvalidQuery is returned when a rule query is not valid CQL.
	ErrInvalidQuery = errors.New("invalid alert query")
	// ErrNilStore is returned when an operation requires a store.
	ErrNilStore = errors.New("alert store is nil")
	// ErrNilEngine is returned when an operation requires an engine.
	ErrNilEngine = errors.New("alert engine is nil")
	// ErrNilQuery is returned when evaluation requires a query engine.
	ErrNilQuery = errors.New("alert query engine is nil")
	// ErrClosed is returned when the engine is used after Stop.
	ErrClosed = errors.New("alert engine is closed")
	// ErrWebhookFailed is returned when webhook delivery does not succeed.
	ErrWebhookFailed = errors.New("alert webhook delivery failed")
)
