package wal

import (
	"encoding/binary"
	"fmt"

	"github.com/suhr25/chronicle/internal/codec"
	"github.com/suhr25/chronicle/internal/model"
)

const recordPrefixSize = 8 + 1 // LSN + type

// RecordType identifies the payload stored in a WAL record.
type RecordType uint8

// WAL record types.
const (
	// RecordTypeLog is a model.LogEntry payload.
	RecordTypeLog RecordType = 1
	// RecordTypeSpan is a model.Span payload.
	RecordTypeSpan RecordType = 2
)

// String returns the canonical name of t.
func (t RecordType) String() string {
	switch t {
	case RecordTypeLog:
		return "log"
	case RecordTypeSpan:
		return "span"
	default:
		return fmt.Sprintf("recordtype(%d)", uint8(t))
	}
}

func (t RecordType) valid() bool {
	return t == RecordTypeLog || t == RecordTypeSpan
}

// Record is a decoded WAL entry returned by Replay.
type Record struct {
	LSN  uint64
	Type RecordType
	Log  *model.LogEntry
	Span *model.Span
}

// Stats is a snapshot of WAL counters.
type Stats struct {
	ActiveSegmentID   uint64
	FirstSegmentID    uint64
	LastLSN           uint64
	SegmentCount      int
	BytesWritten      uint64
	RecordsAppended   uint64
	SyncCount         uint64
	RotateCount       uint64
	TornBytesRepaired int64
}

// ReplayStats summarizes a Replay pass.
type ReplayStats struct {
	SegmentsRead    int
	RecordsReplayed int
	LastLSN         uint64
	TornTail        bool
	TruncatedBytes  int64
}

func appendRecordPayload(dst []byte, lsn uint64, typ RecordType, body []byte) []byte {
	var prefix [recordPrefixSize]byte
	binary.LittleEndian.PutUint64(prefix[:8], lsn)
	prefix[8] = byte(typ)
	dst = append(dst, prefix[:]...)
	return append(dst, body...)
}

func decodeRecord(payload []byte) (Record, error) {
	var rec Record
	if len(payload) < recordPrefixSize {
		return rec, fmt.Errorf("%w: truncated record prefix", ErrCorruptRecord)
	}
	rec.LSN = binary.LittleEndian.Uint64(payload[:8])
	rec.Type = RecordType(payload[8])
	if rec.LSN == 0 {
		return rec, fmt.Errorf("%w: zero lsn", ErrCorruptRecord)
	}
	if !rec.Type.valid() {
		return rec, fmt.Errorf("%w: unknown record type %d", ErrCorruptRecord, rec.Type)
	}

	body := payload[recordPrefixSize:]
	switch rec.Type {
	case RecordTypeLog:
		entry, n, err := codec.DecodeLogEntry(body)
		if err != nil {
			return rec, fmt.Errorf("%w: log payload: %w", ErrCorruptRecord, err)
		}
		if n != len(body) {
			return rec, fmt.Errorf("%w: trailing log payload bytes", ErrCorruptRecord)
		}
		rec.Log = &entry
	case RecordTypeSpan:
		span, n, err := codec.DecodeSpan(body)
		if err != nil {
			return rec, fmt.Errorf("%w: span payload: %w", ErrCorruptRecord, err)
		}
		if n != len(body) {
			return rec, fmt.Errorf("%w: trailing span payload bytes", ErrCorruptRecord)
		}
		rec.Span = &span
	default:
		return rec, fmt.Errorf("%w: unknown record type %d", ErrCorruptRecord, rec.Type)
	}
	return rec, nil
}
