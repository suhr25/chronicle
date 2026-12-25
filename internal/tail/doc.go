// Package tail fans accepted logs and spans out to live subscribers over
// Server-Sent Events and WebSockets.
//
// A Broker receives records from the ingest pipeline and delivers them to
// bounded per-subscriber channels. Publish never blocks: a slow consumer
// increments drop counters instead of stalling ingestion. Each subscriber
// selects logs, spans, or both and may attach a compiled CQL filter that
// reuses query predicate evaluation. Pipeline stages are rejected because
// live tailing streams individual records.
//
// GET /v1/tail streams text/event-stream payloads. GET /v1/tail/ws upgrades
// to a WebSocket that can also accept live filter updates. Both endpoints
// honor client disconnects and broker shutdown.
package tail
