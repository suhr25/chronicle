// Package wal implements Chronicle's crash-safe, segmented write-ahead log.
//
// Records are appended to monotonically numbered segment files and framed with
// the CRC32C codec from internal/codec. Open repairs a torn tail on the active
// segment so a process crash during a write does not prevent recovery. Replay
// walks sealed and active segments in identifier order and reports a torn tail
// on the final segment without treating it as durable corruption.
package wal
