package index

import (
	"encoding/binary"
	"fmt"
	"math"
)

const maxPostingCount = 1 << 28

// EncodePostings appends a delta-varint encoding of postings to dst and
// returns the extended buffer. The input is canonicalized to a sorted,
// de-duplicated list before encoding.
//
// Layout: count uvarint, then count document IDs as unsigned varints where
// the first ID is stored in full and each subsequent ID is stored as the
// delta from its predecessor.
func EncodePostings(dst []byte, postings []uint32) []byte {
	canon := clonePostings(postings)
	canon = sortUnique(canon)
	dst = binary.AppendUvarint(dst, uint64(len(canon)))
	var prev uint32
	for i, id := range canon {
		delta := id
		if i > 0 {
			delta = id - prev
		}
		dst = binary.AppendUvarint(dst, uint64(delta))
		prev = id
	}
	return dst
}

// DecodePostings decodes a posting list produced by EncodePostings.
// src must contain exactly one encoded list.
func DecodePostings(src []byte) ([]uint32, error) {
	postings, n, err := consumePostings(src)
	if err != nil {
		return nil, err
	}
	if n != len(src) {
		return nil, fmt.Errorf("%w: trailing bytes", ErrCorruptPostings)
	}
	return postings, nil
}

func consumePostings(src []byte) ([]uint32, int, error) {
	count, n, err := consumeUvarint(src)
	if err != nil {
		return nil, 0, err
	}
	if count > maxPostingCount {
		return nil, 0, fmt.Errorf("%w: posting count %d exceeds limit", ErrCorruptPostings, count)
	}
	if count == 0 {
		return nil, n, nil
	}

	out := make([]uint32, 0, count)
	off := n
	var prev uint32
	for i := uint64(0); i < count; i++ {
		delta, m, err := consumeUvarint(src[off:])
		if err != nil {
			return nil, 0, err
		}
		off += m
		if delta > math.MaxUint32 {
			return nil, 0, fmt.Errorf("%w: delta overflow", ErrCorruptPostings)
		}
		var id uint32
		if i == 0 {
			id = uint32(delta)
		} else {
			if delta == 0 {
				return nil, 0, fmt.Errorf("%w: duplicate document id", ErrCorruptPostings)
			}
			sum := uint64(prev) + delta
			if sum > math.MaxUint32 {
				return nil, 0, fmt.Errorf("%w: document id overflow", ErrCorruptPostings)
			}
			id = uint32(sum)
		}
		out = append(out, id)
		prev = id
	}
	return out, off, nil
}

func consumeUvarint(src []byte) (uint64, int, error) {
	v, n := binary.Uvarint(src)
	if n == 0 {
		return 0, 0, fmt.Errorf("%w: truncated varint", ErrCorruptPostings)
	}
	if n < 0 {
		return 0, 0, fmt.Errorf("%w: overflowing varint", ErrCorruptPostings)
	}
	return v, n, nil
}
