// Package storage coordinates Chronicle's durable write path, in-memory
// buffering, immutable block persistence, crash recovery, and unified reads.
//
// An Engine appends logs and spans to a segmented WAL under <dataDir>/wal,
// inserts the same records into a sharded memtable, and flushes frozen
// memtables into columnar blocks under <dataDir>/blocks. Each block stores
// zstd-compressed logs and spans, a traces.idx lookup table, inverted indexes
// for label and token filters, and meta.json with the block LSN range.
//
// On Open, leftover temporary block directories are removed, committed blocks
// listed in the durable catalog are loaded, and WAL records newer than the
// highest persisted LSN are replayed into the active memtable so acknowledged
// writes survive restarts. Optional background compaction merges small or
// overlapping blocks, and TTL retention drops blocks whose newest record is
// older than the configured window while preserving the catalog MaxLSN.
package storage
