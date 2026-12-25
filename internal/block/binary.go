package block

import (
	"encoding/binary"
	"fmt"
	"math"
)

func appendUvarint(dst []byte, v uint64) []byte {
	return binary.AppendUvarint(dst, v)
}

func appendUint32(dst []byte, v uint32) []byte {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], v)
	return append(dst, buf[:]...)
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

func zigzagEncode(v int64) uint64 {
	return uint64((v << 1) ^ (v >> 63))
}

func zigzagDecode(v uint64) int64 {
	return int64((v >> 1) ^ uint64(-int64(v&1)))
}

func consumeUvarint(src []byte) (uint64, int, error) {
	v, n := binary.Uvarint(src)
	if n == 0 {
		return 0, 0, fmt.Errorf("%w: truncated varint", ErrCorruptBlock)
	}
	if n < 0 {
		return 0, 0, fmt.Errorf("%w: overflowing varint", ErrCorruptBlock)
	}
	return v, n, nil
}

func consumeUint32(src []byte) (uint32, int, error) {
	if len(src) < 4 {
		return 0, 0, fmt.Errorf("%w: truncated uint32", ErrCorruptBlock)
	}
	return binary.LittleEndian.Uint32(src[:4]), 4, nil
}

func consumeUint64(src []byte) (uint64, int, error) {
	if len(src) < 8 {
		return 0, 0, fmt.Errorf("%w: truncated uint64", ErrCorruptBlock)
	}
	return binary.LittleEndian.Uint64(src[:8]), 8, nil
}

func consumeInt64(src []byte) (int64, int, error) {
	v, n, err := consumeUint64(src)
	return int64(v), n, err
}

func consumeBytes(src []byte, n int) ([]byte, int, error) {
	if n < 0 {
		return nil, 0, fmt.Errorf("%w: negative length", ErrCorruptBlock)
	}
	if len(src) < n {
		return nil, 0, fmt.Errorf("%w: truncated bytes", ErrCorruptBlock)
	}
	return src[:n], n, nil
}

func consumeString(src []byte) (string, int, error) {
	nlen, n, err := consumeUvarint(src)
	if err != nil {
		return "", 0, err
	}
	if nlen > uint64(math.MaxInt) {
		return "", 0, fmt.Errorf("%w: string length overflow", ErrCorruptBlock)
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
	if v > maxChunkRecords {
		return 0, 0, fmt.Errorf("%w: count %d exceeds limit", ErrCorruptBlock, v)
	}
	return int(v), n, nil
}
