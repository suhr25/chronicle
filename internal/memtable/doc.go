// Package memtable implements Chronicle's sharded, concurrent in-memory write
// buffer for log entries and spans.
//
// Incoming records are cloned, then routed to a power-of-two shard so
// concurrent writers contend on independent locks. Logs are sharded by the
// canonical label fingerprint, falling back to service and timestamp when a
// record has no labels. Spans are sharded by trace identifier so every span
// of a trace lands on the same shard and GetTrace can consult a single index.
//
// A Table accepts writes until Freeze seals it and returns an immutable
// Snapshot whose logs and spans are sorted for persistence into columnar
// blocks. Manager keeps one active Table plus an ordered queue of frozen
// snapshots awaiting flush, so readers can scan active and frozen data
// without blocking writers.
package memtable
