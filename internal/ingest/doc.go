// Package ingest accepts HTTP JSON and NDJSON log and span batches, applies
// admission control, and flushes validated records to durable storage.
//
// Handlers decompress gzip and zstd request bodies under a strict size cap,
// reject malformed payloads, and shed load with 429 responses when the token
// bucket or bounded queue is saturated. An Ingester micro-batches accepted
// records onto storage.Engine and drains remaining work on Close.
package ingest
