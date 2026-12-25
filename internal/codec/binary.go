package codec

import (
	"encoding/binary"
	"fmt"
	"math"
	"sort"

	"github.com/suhr25/chronicle/internal/model"
)

const (
	recordVersion1 = 1
	maxItemCount   = 1 << 20
)

func appendUvarint(dst []byte, v uint64) []byte {
	return binary.AppendUvarint(dst, v)
}

func appendUint64(dst []byte, v uint64) []byte {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	return append(dst, buf[:]...)
}

func appendInt64(dst []byte, v int64) []byte {
	return appendUint64(dst, uint64(v))
}

func appendString(dst []byte, s string) []byte {
	dst = appendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func appendBytes(dst, b []byte) []byte {
	return append(dst, b...)
}

func consumeUvarint(src []byte) (uint64, int, error) {
	v, n := binary.Uvarint(src)
	if n == 0 {
		return 0, 0, ErrTruncated
	}
	if n < 0 {
		return 0, 0, fmt.Errorf("%w: overflowing varint", ErrCorruptFrame)
	}
	return v, n, nil
}

func consumeUint64(src []byte) (uint64, int, error) {
	if len(src) < 8 {
		return 0, 0, ErrTruncated
	}
	return binary.LittleEndian.Uint64(src[:8]), 8, nil
}

func consumeInt64(src []byte) (int64, int, error) {
	v, n, err := consumeUint64(src)
	return int64(v), n, err
}

func consumeBytes(src []byte, n int) ([]byte, int, error) {
	if n < 0 {
		return nil, 0, fmt.Errorf("%w: negative length", ErrCorruptFrame)
	}
	if len(src) < n {
		return nil, 0, ErrTruncated
	}
	return src[:n], n, nil
}

func consumeString(src []byte) (string, int, error) {
	nlen, n, err := consumeUvarint(src)
	if err != nil {
		return "", 0, err
	}
	if nlen > uint64(math.MaxInt) {
		return "", 0, fmt.Errorf("%w: string length overflow", ErrCorruptFrame)
	}
	raw, m, err := consumeBytes(src[n:], int(nlen))
	if err != nil {
		return "", 0, err
	}
	return string(raw), n + m, nil
}

func consumeCount(src []byte) (int, int, error) {
	v, n, err := consumeUvarint(src)
	if err != nil {
		return 0, 0, err
	}
	if v > maxItemCount {
		return 0, 0, fmt.Errorf("%w: item count %d exceeds limit", ErrCorruptFrame, v)
	}
	return int(v), n, nil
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
