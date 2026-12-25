// Package codec implements Chronicle's versioned binary encoding for log
// entries, spans, and checksummed storage frames.
//
// Encoders append to caller-owned buffers so hot-path writers can reuse
// allocations. Decoders perform strict bounds checking and return typed
// errors for truncated, corrupt, or unsupported inputs.
package codec
