// Package loadgen generates correlated microservice traces and logs and
// exports them to Chronicle over JSON HTTP, OTLP/HTTP, or OTLP/gRPC.
//
// The generator models an e-commerce topology (api-gateway, auth-service,
// order-service, payment-service, inventory-service, postgres-db, and
// notification-service) with parent-child span trees, nested latencies,
// occasional error propagation, and slow-tail spikes. Each span is paired
// with structured logs that reuse the same trace and span identifiers so
// Log Explorer, Live Tail, Trace Waterfall, and Service Map views populate
// from a single run.
//
// A Runner fans generation across workers, optionally paces traces per
// second, and records thread-safe throughput and latency statistics in a
// Report. Rate 0 sends as fast as the target accepts batches.
package loadgen
