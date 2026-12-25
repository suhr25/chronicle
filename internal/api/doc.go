// Package api exposes Chronicle query, trace, service, and telemetry HTTP
// endpoints under /v1.
//
// Query handlers accept CQL over GET and POST, apply a default one-hour
// lookback, cap page size, and return opaque base64url cursors for stable
// pagination. Trace handlers assemble waterfalls from stored spans, and
// service handlers report per-service latency plus the inferred dependency
// graph. Responses use JSON with hex identifiers, human-readable severity,
// RFC3339Nano timestamps, and millisecond durations. CORS preflight and
// request timeouts are applied so browser clients can call the same routes.
package api
