package codec

import (
	"fmt"

	"github.com/suhr25/chronicle/internal/model"
)

// AppendLogEntry appends the versioned binary encoding of entry to dst.
// Labels are written in canonical order and attributes are written in sorted
// key order so the encoding is deterministic.
func AppendLogEntry(dst []byte, entry model.LogEntry) []byte {
	dst = append(dst, recordVersion1)
	dst = appendInt64(dst, entry.Timestamp)
	dst = appendInt64(dst, entry.ObservedTimestamp)
	dst = append(dst, byte(entry.Severity))
	dst = appendString(dst, entry.Service)
	dst = appendString(dst, entry.Body)
	dst = appendBytes(dst, entry.TraceID[:])
	dst = appendBytes(dst, entry.SpanID[:])
	dst = appendLabels(dst, entry.Labels)
	dst = appendAttributes(dst, entry.Attributes)
	return dst
}

// DecodeLogEntry parses a log entry from src. n is the number of bytes consumed.
func DecodeLogEntry(src []byte) (model.LogEntry, int, error) {
	var entry model.LogEntry
	if len(src) < 1 {
		return entry, 0, ErrTruncated
	}
	if src[0] != recordVersion1 {
		return entry, 0, fmt.Errorf("%w: log version %d", ErrUnsupportedVersion, src[0])
	}
	off := 1

	ts, n, err := consumeInt64(src[off:])
	if err != nil {
		return entry, 0, err
	}
	off += n
	entry.Timestamp = ts

	ots, n, err := consumeInt64(src[off:])
	if err != nil {
		return entry, 0, err
	}
	off += n
	entry.ObservedTimestamp = ots

	if len(src) < off+1 {
		return entry, 0, ErrTruncated
	}
	entry.Severity = model.Severity(src[off])
	off++

	service, n, err := consumeString(src[off:])
	if err != nil {
		return entry, 0, err
	}
	off += n
	entry.Service = service

	body, n, err := consumeString(src[off:])
	if err != nil {
		return entry, 0, err
	}
	off += n
	entry.Body = body

	raw, n, err := consumeBytes(src[off:], 16)
	if err != nil {
		return entry, 0, err
	}
	copy(entry.TraceID[:], raw)
	off += n

	raw, n, err = consumeBytes(src[off:], 8)
	if err != nil {
		return entry, 0, err
	}
	copy(entry.SpanID[:], raw)
	off += n

	labels, n, err := consumeLabels(src[off:])
	if err != nil {
		return entry, 0, err
	}
	off += n
	entry.Labels = labels

	attrs, n, err := consumeAttributes(src[off:])
	if err != nil {
		return entry, 0, err
	}
	off += n
	entry.Attributes = attrs

	return entry, off, nil
}
