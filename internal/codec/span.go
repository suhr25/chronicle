package codec

import (
	"fmt"

	"github.com/suhr25/chronicle/internal/model"
)

// AppendSpan appends the versioned binary encoding of span to dst.
// Labels are written in canonical order and attributes are written in sorted
// key order so the encoding is deterministic.
func AppendSpan(dst []byte, span model.Span) []byte {
	dst = append(dst, recordVersion1)
	dst = appendBytes(dst, span.TraceID[:])
	dst = appendBytes(dst, span.SpanID[:])
	dst = appendBytes(dst, span.ParentSpanID[:])
	dst = appendString(dst, span.Name)
	dst = appendString(dst, span.Service)
	dst = append(dst, byte(span.Kind))
	dst = appendInt64(dst, span.StartTime)
	dst = appendInt64(dst, span.EndTime)
	dst = append(dst, byte(span.StatusCode))
	dst = appendString(dst, span.StatusMessage)
	dst = appendLabels(dst, span.Labels)
	dst = appendAttributes(dst, span.Attributes)
	dst = appendUvarint(dst, uint64(len(span.Events)))
	for _, ev := range span.Events {
		dst = appendInt64(dst, ev.Timestamp)
		dst = appendString(dst, ev.Name)
		dst = appendAttributes(dst, ev.Attributes)
	}
	return dst
}

// DecodeSpan parses a span from src. n is the number of bytes consumed.
func DecodeSpan(src []byte) (model.Span, int, error) {
	var span model.Span
	if len(src) < 1 {
		return span, 0, ErrTruncated
	}
	if src[0] != recordVersion1 {
		return span, 0, fmt.Errorf("%w: span version %d", ErrUnsupportedVersion, src[0])
	}
	off := 1

	raw, n, err := consumeBytes(src[off:], 16)
	if err != nil {
		return span, 0, err
	}
	copy(span.TraceID[:], raw)
	off += n

	raw, n, err = consumeBytes(src[off:], 8)
	if err != nil {
		return span, 0, err
	}
	copy(span.SpanID[:], raw)
	off += n

	raw, n, err = consumeBytes(src[off:], 8)
	if err != nil {
		return span, 0, err
	}
	copy(span.ParentSpanID[:], raw)
	off += n

	name, n, err := consumeString(src[off:])
	if err != nil {
		return span, 0, err
	}
	off += n
	span.Name = name

	service, n, err := consumeString(src[off:])
	if err != nil {
		return span, 0, err
	}
	off += n
	span.Service = service

	if len(src) < off+1 {
		return span, 0, ErrTruncated
	}
	span.Kind = model.SpanKind(src[off])
	off++

	start, n, err := consumeInt64(src[off:])
	if err != nil {
		return span, 0, err
	}
	off += n
	span.StartTime = start

	end, n, err := consumeInt64(src[off:])
	if err != nil {
		return span, 0, err
	}
	off += n
	span.EndTime = end

	if len(src) < off+1 {
		return span, 0, ErrTruncated
	}
	span.StatusCode = model.SpanStatusCode(src[off])
	off++

	msg, n, err := consumeString(src[off:])
	if err != nil {
		return span, 0, err
	}
	off += n
	span.StatusMessage = msg

	labels, n, err := consumeLabels(src[off:])
	if err != nil {
		return span, 0, err
	}
	off += n
	span.Labels = labels

	attrs, n, err := consumeAttributes(src[off:])
	if err != nil {
		return span, 0, err
	}
	off += n
	span.Attributes = attrs

	eventCount, n, err := consumeCount(src[off:])
	if err != nil {
		return span, 0, err
	}
	off += n
	if eventCount > 0 {
		span.Events = make([]model.SpanEvent, 0, eventCount)
		for i := 0; i < eventCount; i++ {
			var ev model.SpanEvent
			ts, m, err := consumeInt64(src[off:])
			if err != nil {
				return span, 0, err
			}
			off += m
			ev.Timestamp = ts

			evName, m, err := consumeString(src[off:])
			if err != nil {
				return span, 0, err
			}
			off += m
			ev.Name = evName

			evAttrs, m, err := consumeAttributes(src[off:])
			if err != nil {
				return span, 0, err
			}
			off += m
			ev.Attributes = evAttrs
			span.Events = append(span.Events, ev)
		}
	}

	return span, off, nil
}
