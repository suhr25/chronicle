// Package compaction merges small or time-overlapping immutable blocks and
// expires blocks that fall outside the configured retention window.
//
// Plan selects candidate groups from block metadata without rewriting data.
// CompactGroup reads every source block, writes a new time-ordered columnar
// block with fresh inverted indexes, and records the combined LSN range so
// WAL recovery remains exact. PlanExpired identifies committed blocks whose
// newest record is older than the retention TTL.
package compaction
