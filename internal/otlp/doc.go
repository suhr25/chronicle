// Package otlp accepts OpenTelemetry Protocol log and trace exports over
// HTTP and gRPC, translates them into Chronicle model records, and submits
// those records to the ingest pipeline.
//
// HTTP handlers mount OTLP paths that do not collide with the JSON ingest
// API, decode protobuf and JSON payloads, and honor gzip and zstd content
// encodings under the ingest body-size cap. The gRPC server implements the
// OTLP LogsService and TraceService Export RPCs, enforces a maximum receive
// message size, and maps admission failures onto standard gRPC status codes.
package otlp
