package memtable

import (
	"unsafe"

	"github.com/suhr25/chronicle/internal/model"
)

const (
	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

func logFootprint(e *model.LogEntry) int64 {
	n := int64(unsafe.Sizeof(*e)) + int64(len(e.Service)+len(e.Body)) + 8
	n += labelsFootprint(e.Labels)
	n += attrsFootprint(e.Attributes)
	return n
}

func spanFootprint(s *model.Span) int64 {
	n := int64(unsafe.Sizeof(*s)) + int64(len(s.Name)+len(s.Service)+len(s.StatusMessage)) + 8
	n += labelsFootprint(s.Labels)
	n += attrsFootprint(s.Attributes)
	for i := range s.Events {
		n += int64(unsafe.Sizeof(s.Events[i])) + int64(len(s.Events[i].Name))
		n += attrsFootprint(s.Events[i].Attributes)
	}
	return n
}

func labelsFootprint(ls model.Labels) int64 {
	var n int64
	for _, lab := range ls {
		n += int64(len(lab.Key)+len(lab.Value)) + 16
	}
	return n
}

func attrsFootprint(attrs map[string]string) int64 {
	var n int64
	for k, v := range attrs {
		n += int64(len(k)+len(v)) + 16
	}
	return n
}

func hashTraceID(id model.TraceID) uint64 {
	h := uint64(fnvOffset64)
	for i := 0; i < len(id); i++ {
		h ^= uint64(id[i])
		h *= fnvPrime64
	}
	return h
}

func hashLogFallback(service string, ts int64) uint64 {
	h := uint64(fnvOffset64)
	for i := 0; i < len(service); i++ {
		h ^= uint64(service[i])
		h *= fnvPrime64
	}
	h ^= 0xff
	h *= fnvPrime64
	u := uint64(ts)
	for i := 0; i < 8; i++ {
		h ^= uint64(byte(u >> (8 * i)))
		h *= fnvPrime64
	}
	return h
}

func logShardIndex(e *model.LogEntry, mask uint64) int {
	var key uint64
	if len(e.Labels) > 0 {
		key = e.Labels.Fingerprint()
	} else {
		key = hashLogFallback(e.Service, e.Timestamp)
	}
	return int(key & mask)
}

func spanShardIndex(id model.TraceID, mask uint64) int {
	return int(hashTraceID(id) & mask)
}

func compareTraceID(a, b model.TraceID) int {
	for i := 0; i < len(a); i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}
