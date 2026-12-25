// Package block implements Chronicle's immutable, time-partitioned on-disk
// storage blocks for logs and spans.
//
// Each block is a directory under <dataDir>/blocks/<blockID>/ containing
// meta.json, zstd-compressed columnar logs.blk and spans.blk files, and a
// traces.idx lookup table. Writers emit a temporary directory, fsync its
// contents, and rename it into place so a crash never leaves a partial block
// visible to readers. Chunk directories record per-chunk time bounds so range
// queries can skip compressed payloads that fall outside the requested window.
package block
