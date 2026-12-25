package block

import (
	"fmt"
	"sort"

	"github.com/suhr25/chronicle/internal/model"
)

const (
	chunkPayloadVersion = 1
	maxChunkRecords     = 1 << 20
)

func encodeLogChunk(logs []*model.LogEntry) ([]byte, error) {
	n := len(logs)
	if n == 0 {
		return nil, fmt.Errorf("%w: empty log chunk", ErrInvalidBlock)
	}
	dst := make([]byte, 0, n*64)
	dst = append(dst, chunkPayloadVersion)
	dst = appendUvarint(dst, uint64(n))

	dst = appendInt64(dst, logs[0].Timestamp)
	prev := logs[0].Timestamp
	for i := 1; i < n; i++ {
		dst = appendUvarint(dst, zigzagEncode(logs[i].Timestamp-prev))
		prev = logs[i].Timestamp
	}

	for _, entry := range logs {
		dst = appendUvarint(dst, zigzagEncode(entry.ObservedTimestamp-entry.Timestamp))
	}

	for _, entry := range logs {
		dst = append(dst, byte(entry.Severity))
	}

	services := make([]string, n)
	bodies := make([]string, n)
	for i, entry := range logs {
		services[i] = entry.Service
		bodies[i] = entry.Body
	}
	dst = encodeDictStrings(dst, services)
	dst = encodeDictStrings(dst, bodies)

	for _, entry := range logs {
		dst = append(dst, entry.TraceID[:]...)
		dst = append(dst, entry.SpanID[:]...)
	}
	for _, entry := range logs {
		dst = appendLabels(dst, entry.Labels)
		dst = appendAttributes(dst, entry.Attributes)
	}
	return dst, nil
}

func decodeLogChunk(src []byte) ([]*model.LogEntry, error) {
	if len(src) < 1 {
		return nil, fmt.Errorf("%w: truncated log chunk", ErrCorruptBlock)
	}
	if src[0] != chunkPayloadVersion {
		return nil, fmt.Errorf("%w: log chunk version %d", ErrCorruptBlock, src[0])
	}
	off := 1
	n, m, err := consumeCount(src[off:])
	if err != nil {
		return nil, err
	}
	off += m
	if n == 0 {
		return nil, fmt.Errorf("%w: empty log chunk payload", ErrCorruptBlock)
	}

	timestamps := make([]int64, n)
	first, m, err := consumeInt64(src[off:])
	if err != nil {
		return nil, err
	}
	off += m
	timestamps[0] = first
	for i := 1; i < n; i++ {
		var delta uint64
		var k int
		delta, k, err = consumeUvarint(src[off:])
		if err != nil {
			return nil, err
		}
		off += k
		timestamps[i] = timestamps[i-1] + zigzagDecode(delta)
	}

	observed := make([]int64, n)
	for i := 0; i < n; i++ {
		var delta uint64
		var k int
		delta, k, err = consumeUvarint(src[off:])
		if err != nil {
			return nil, err
		}
		off += k
		observed[i] = timestamps[i] + zigzagDecode(delta)
	}

	if len(src) < off+n {
		return nil, fmt.Errorf("%w: truncated severities", ErrCorruptBlock)
	}
	severities := src[off : off+n]
	off += n

	services, m, err := decodeDictStrings(src[off:], n)
	if err != nil {
		return nil, err
	}
	off += m
	bodies, m, err := decodeDictStrings(src[off:], n)
	if err != nil {
		return nil, err
	}
	off += m

	need := n * (16 + 8)
	if len(src) < off+need {
		return nil, fmt.Errorf("%w: truncated trace context", ErrCorruptBlock)
	}

	out := make([]*model.LogEntry, n)
	for i := 0; i < n; i++ {
		entry := &model.LogEntry{
			Timestamp:         timestamps[i],
			ObservedTimestamp: observed[i],
			Severity:          model.Severity(severities[i]),
			Service:           services[i],
			Body:              bodies[i],
		}
		copy(entry.TraceID[:], src[off:off+16])
		off += 16
		copy(entry.SpanID[:], src[off:off+8])
		off += 8
		out[i] = entry
	}
	for i := 0; i < n; i++ {
		labels, k, err := consumeLabels(src[off:])
		if err != nil {
			return nil, err
		}
		off += k
		attrs, k, err := consumeAttributes(src[off:])
		if err != nil {
			return nil, err
		}
		off += k
		out[i].Labels = labels
		out[i].Attributes = attrs
	}
	if off != len(src) {
		return nil, fmt.Errorf("%w: trailing log chunk bytes", ErrCorruptBlock)
	}
	return out, nil
}

func encodeSpanChunk(spans []*model.Span) ([]byte, error) {
	n := len(spans)
	if n == 0 {
		return nil, fmt.Errorf("%w: empty span chunk", ErrInvalidBlock)
	}
	dst := make([]byte, 0, n*96)
	dst = append(dst, chunkPayloadVersion)
	dst = appendUvarint(dst, uint64(n))

	dst = appendInt64(dst, spans[0].StartTime)
	prev := spans[0].StartTime
	for i := 1; i < n; i++ {
		dst = appendUvarint(dst, zigzagEncode(spans[i].StartTime-prev))
		prev = spans[i].StartTime
	}
	for _, span := range spans {
		dst = appendUvarint(dst, zigzagEncode(span.EndTime-span.StartTime))
	}

	for _, span := range spans {
		dst = append(dst, span.TraceID[:]...)
		dst = append(dst, span.SpanID[:]...)
		dst = append(dst, span.ParentSpanID[:]...)
	}

	names := make([]string, n)
	services := make([]string, n)
	messages := make([]string, n)
	for i, span := range spans {
		names[i] = span.Name
		services[i] = span.Service
		messages[i] = span.StatusMessage
		dst = append(dst, byte(span.Kind), byte(span.StatusCode))
	}
	dst = encodeDictStrings(dst, names)
	dst = encodeDictStrings(dst, services)
	dst = encodeDictStrings(dst, messages)

	for _, span := range spans {
		dst = appendLabels(dst, span.Labels)
		dst = appendAttributes(dst, span.Attributes)
		dst = appendUvarint(dst, uint64(len(span.Events)))
		for _, ev := range span.Events {
			dst = appendInt64(dst, ev.Timestamp)
			dst = appendString(dst, ev.Name)
			dst = appendAttributes(dst, ev.Attributes)
		}
	}
	return dst, nil
}

func decodeSpanChunk(src []byte) ([]*model.Span, error) {
	if len(src) < 1 {
		return nil, fmt.Errorf("%w: truncated span chunk", ErrCorruptBlock)
	}
	if src[0] != chunkPayloadVersion {
		return nil, fmt.Errorf("%w: span chunk version %d", ErrCorruptBlock, src[0])
	}
	off := 1
	n, m, err := consumeCount(src[off:])
	if err != nil {
		return nil, err
	}
	off += m
	if n == 0 {
		return nil, fmt.Errorf("%w: empty span chunk payload", ErrCorruptBlock)
	}

	starts := make([]int64, n)
	first, m, err := consumeInt64(src[off:])
	if err != nil {
		return nil, err
	}
	off += m
	starts[0] = first
	for i := 1; i < n; i++ {
		var delta uint64
		var k int
		delta, k, err = consumeUvarint(src[off:])
		if err != nil {
			return nil, err
		}
		off += k
		starts[i] = starts[i-1] + zigzagDecode(delta)
	}
	ends := make([]int64, n)
	for i := 0; i < n; i++ {
		var delta uint64
		var k int
		delta, k, err = consumeUvarint(src[off:])
		if err != nil {
			return nil, err
		}
		off += k
		ends[i] = starts[i] + zigzagDecode(delta)
	}

	need := n * (16 + 8 + 8 + 2)
	if len(src) < off+need {
		return nil, fmt.Errorf("%w: truncated span identifiers", ErrCorruptBlock)
	}

	out := make([]*model.Span, n)
	for i := 0; i < n; i++ {
		span := &model.Span{
			StartTime: starts[i],
			EndTime:   ends[i],
		}
		copy(span.TraceID[:], src[off:off+16])
		off += 16
		copy(span.SpanID[:], src[off:off+8])
		off += 8
		copy(span.ParentSpanID[:], src[off:off+8])
		off += 8
		out[i] = span
	}
	for i := 0; i < n; i++ {
		if len(src) < off+2 {
			return nil, fmt.Errorf("%w: truncated span kind", ErrCorruptBlock)
		}
		out[i].Kind = model.SpanKind(src[off])
		out[i].StatusCode = model.SpanStatusCode(src[off+1])
		off += 2
	}

	names, m, err := decodeDictStrings(src[off:], n)
	if err != nil {
		return nil, err
	}
	off += m
	services, m, err := decodeDictStrings(src[off:], n)
	if err != nil {
		return nil, err
	}
	off += m
	messages, m, err := decodeDictStrings(src[off:], n)
	if err != nil {
		return nil, err
	}
	off += m

	for i := 0; i < n; i++ {
		out[i].Name = names[i]
		out[i].Service = services[i]
		out[i].StatusMessage = messages[i]

		labels, k, err := consumeLabels(src[off:])
		if err != nil {
			return nil, err
		}
		off += k
		attrs, k, err := consumeAttributes(src[off:])
		if err != nil {
			return nil, err
		}
		off += k
		out[i].Labels = labels
		out[i].Attributes = attrs

		eventCount, k, err := consumeCount(src[off:])
		if err != nil {
			return nil, err
		}
		off += k
		if eventCount > 0 {
			out[i].Events = make([]model.SpanEvent, 0, eventCount)
			for j := 0; j < eventCount; j++ {
				var ev model.SpanEvent
				ts, p, err := consumeInt64(src[off:])
				if err != nil {
					return nil, err
				}
				off += p
				ev.Timestamp = ts
				name, p, err := consumeString(src[off:])
				if err != nil {
					return nil, err
				}
				off += p
				ev.Name = name
				evAttrs, p, err := consumeAttributes(src[off:])
				if err != nil {
					return nil, err
				}
				off += p
				ev.Attributes = evAttrs
				out[i].Events = append(out[i].Events, ev)
			}
		}
	}
	if off != len(src) {
		return nil, fmt.Errorf("%w: trailing span chunk bytes", ErrCorruptBlock)
	}
	return out, nil
}

func encodeDictStrings(dst []byte, values []string) []byte {
	index := make(map[string]uint64, len(values))
	dict := make([]string, 0)
	ids := make([]uint64, len(values))
	for i, v := range values {
		id, ok := index[v]
		if !ok {
			id = uint64(len(dict))
			index[v] = id
			dict = append(dict, v)
		}
		ids[i] = id
	}
	dst = appendUvarint(dst, uint64(len(dict)))
	for _, s := range dict {
		dst = appendString(dst, s)
	}
	for _, id := range ids {
		dst = appendUvarint(dst, id)
	}
	return dst
}

func decodeDictStrings(src []byte, n int) ([]string, int, error) {
	dictLen, off, err := consumeCount(src)
	if err != nil {
		return nil, 0, err
	}
	dict := make([]string, dictLen)
	for i := 0; i < dictLen; i++ {
		s, m, err := consumeString(src[off:])
		if err != nil {
			return nil, 0, err
		}
		off += m
		dict[i] = s
	}
	out := make([]string, n)
	for i := 0; i < n; i++ {
		id, m, err := consumeUvarint(src[off:])
		if err != nil {
			return nil, 0, err
		}
		off += m
		if id >= uint64(dictLen) {
			return nil, 0, fmt.Errorf("%w: dictionary index %d", ErrCorruptBlock, id)
		}
		out[i] = dict[id]
	}
	return out, off, nil
}

func appendLabels(dst []byte, labels model.Labels) []byte {
	canonical := labels.Canonical()
	dst = appendUvarint(dst, uint64(len(canonical)))
	for _, lab := range canonical {
		dst = appendString(dst, lab.Key)
		dst = appendString(dst, lab.Value)
	}
	return dst
}

func consumeLabels(src []byte) (model.Labels, int, error) {
	count, n, err := consumeCount(src)
	if err != nil {
		return nil, 0, err
	}
	if count == 0 {
		return nil, n, nil
	}
	labels := make(model.Labels, 0, count)
	off := n
	for i := 0; i < count; i++ {
		key, m, err := consumeString(src[off:])
		if err != nil {
			return nil, 0, err
		}
		off += m
		value, m, err := consumeString(src[off:])
		if err != nil {
			return nil, 0, err
		}
		off += m
		labels = append(labels, model.Label{Key: key, Value: value})
	}
	return labels, off, nil
}

func appendAttributes(dst []byte, attrs map[string]string) []byte {
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	dst = appendUvarint(dst, uint64(len(keys)))
	for _, k := range keys {
		dst = appendString(dst, k)
		dst = appendString(dst, attrs[k])
	}
	return dst
}

func consumeAttributes(src []byte) (map[string]string, int, error) {
	count, n, err := consumeCount(src)
	if err != nil {
		return nil, 0, err
	}
	if count == 0 {
		return nil, n, nil
	}
	attrs := make(map[string]string, count)
	off := n
	for i := 0; i < count; i++ {
		key, m, err := consumeString(src[off:])
		if err != nil {
			return nil, 0, err
		}
		off += m
		value, m, err := consumeString(src[off:])
		if err != nil {
			return nil, 0, err
		}
		off += m
		attrs[key] = value
	}
	return attrs, off, nil
}
