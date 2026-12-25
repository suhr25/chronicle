package index

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"sort"

	"github.com/suhr25/chronicle/internal/codec"
)

const (
	indexMagic0   = 'C'
	indexMagic1   = 'H'
	indexMagic2   = 'R'
	indexMagic3   = 'I'
	indexMagic4   = 'D'
	indexMagic5   = 'X'
	indexMagic6   = 0x00
	indexMagic7   = 0x01
	indexVersion  = 1
	indexHeader   = 8 + 1
	indexCRCSize  = 4
	maxSymbolLen  = 1 << 16
	maxSymbolKeys = 1 << 22
)

var indexMagic = []byte{
	indexMagic0, indexMagic1, indexMagic2, indexMagic3,
	indexMagic4, indexMagic5, indexMagic6, indexMagic7,
}

func (idx *Index) writeTo(w io.Writer) (int64, error) {
	payload := idx.encode()
	n, err := w.Write(payload)
	if err != nil {
		return int64(n), fmt.Errorf("index: write: %w", err)
	}
	return int64(n), nil
}

func (idx *Index) encode() []byte {
	buf := make([]byte, 0, 256)
	buf = append(buf, indexMagic...)
	buf = append(buf, indexVersion)
	buf = EncodePostings(buf, idx.allDocs)

	keys := sortedKeys(idx.labels)
	buf = binary.AppendUvarint(buf, uint64(len(keys)))
	for _, key := range keys {
		buf = appendString(buf, key)
		values := idx.labels[key]
		valueKeys := sortedValueKeys(values)
		buf = binary.AppendUvarint(buf, uint64(len(valueKeys)))
		for _, value := range valueKeys {
			buf = appendString(buf, value)
			buf = EncodePostings(buf, values[value])
		}
	}

	tokens := sortedTokenKeys(idx.tokens)
	buf = binary.AppendUvarint(buf, uint64(len(tokens)))
	for _, tok := range tokens {
		buf = appendString(buf, tok)
		buf = EncodePostings(buf, idx.tokens[tok])
	}

	sum := codec.ChecksumCRC32C(buf)
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], sum)
	return append(buf, crc[:]...)
}

func decodeIndex(src []byte) (*Index, error) {
	if len(src) < indexHeader+indexCRCSize {
		return nil, fmt.Errorf("%w: truncated header", ErrCorruptIndex)
	}
	for i := 0; i < len(indexMagic); i++ {
		if src[i] != indexMagic[i] {
			return nil, fmt.Errorf("%w: bad magic", ErrCorruptIndex)
		}
	}
	if src[8] != indexVersion {
		return nil, fmt.Errorf("%w: version %d", ErrCorruptIndex, src[8])
	}

	body := src[:len(src)-indexCRCSize]
	want := binary.LittleEndian.Uint32(src[len(src)-indexCRCSize:])
	got := codec.ChecksumCRC32C(body)
	if got != want {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrCorruptIndex)
	}

	off := indexHeader
	docs, n, err := consumePostings(body[off:])
	if err != nil {
		return nil, fmt.Errorf("%w: document ids: %w", ErrCorruptIndex, err)
	}
	off += n

	keyCount, n, err := consumeCount(body[off:])
	if err != nil {
		return nil, err
	}
	off += n

	idx := &Index{
		allDocs: docs,
		labels:  make(map[string]map[string][]uint32, keyCount),
		tokens:  make(map[string][]uint32),
	}

	for i := 0; i < keyCount; i++ {
		var key string
		var m int
		key, m, err = consumeString(body[off:])
		if err != nil {
			return nil, err
		}
		off += m
		if key == "" {
			return nil, fmt.Errorf("%w: empty label key", ErrCorruptIndex)
		}
		if _, exists := idx.labels[key]; exists {
			return nil, fmt.Errorf("%w: duplicate label key", ErrCorruptIndex)
		}

		var valueCount int
		valueCount, m, err = consumeCount(body[off:])
		if err != nil {
			return nil, err
		}
		off += m
		values := make(map[string][]uint32, valueCount)
		for j := 0; j < valueCount; j++ {
			var value string
			value, m, err = consumeString(body[off:])
			if err != nil {
				return nil, err
			}
			off += m
			if _, exists := values[value]; exists {
				return nil, fmt.Errorf("%w: duplicate label value", ErrCorruptIndex)
			}
			var postings []uint32
			postings, m, err = consumePostings(body[off:])
			if err != nil {
				return nil, fmt.Errorf("%w: label postings: %w", ErrCorruptIndex, err)
			}
			off += m
			values[value] = postings
		}
		idx.labels[key] = values
	}

	var tokenCount int
	tokenCount, n, err = consumeCount(body[off:])
	if err != nil {
		return nil, err
	}
	off += n
	for i := 0; i < tokenCount; i++ {
		var tok string
		var m int
		tok, m, err = consumeString(body[off:])
		if err != nil {
			return nil, err
		}
		off += m
		if tok == "" {
			return nil, fmt.Errorf("%w: empty token", ErrCorruptIndex)
		}
		if _, exists := idx.tokens[tok]; exists {
			return nil, fmt.Errorf("%w: duplicate token", ErrCorruptIndex)
		}
		var postings []uint32
		postings, m, err = consumePostings(body[off:])
		if err != nil {
			return nil, fmt.Errorf("%w: token postings: %w", ErrCorruptIndex, err)
		}
		off += m
		idx.tokens[tok] = postings
	}
	if off != len(body) {
		return nil, fmt.Errorf("%w: trailing payload bytes", ErrCorruptIndex)
	}
	idx.recomputeStats()
	return idx, nil
}

func appendString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func consumeCount(src []byte) (int, int, error) {
	v, n, err := consumeUvarint(src)
	if err != nil {
		return 0, 0, fmt.Errorf("%w: %w", ErrCorruptIndex, err)
	}
	if v > maxSymbolKeys {
		return 0, 0, fmt.Errorf("%w: count %d exceeds limit", ErrCorruptIndex, v)
	}
	return int(v), n, nil
}

func consumeString(src []byte) (string, int, error) {
	nlen, n, err := consumeUvarint(src)
	if err != nil {
		return "", 0, fmt.Errorf("%w: %w", ErrCorruptIndex, err)
	}
	if nlen > maxSymbolLen {
		return "", 0, fmt.Errorf("%w: symbol length %d exceeds limit", ErrCorruptIndex, nlen)
	}
	if nlen > uint64(math.MaxInt) {
		return "", 0, fmt.Errorf("%w: symbol length overflow", ErrCorruptIndex)
	}
	size := int(nlen)
	if len(src[n:]) < size {
		return "", 0, fmt.Errorf("%w: truncated symbol", ErrCorruptIndex)
	}
	return string(src[n : n+size]), n + size, nil
}

func sortedKeys(labels map[string]map[string][]uint32) []string {
	if len(labels) == 0 {
		return nil
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedValueKeys(values map[string][]uint32) []string {
	if len(values) == 0 {
		return nil
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedTokenKeys(tokens map[string][]uint32) []string {
	if len(tokens) == 0 {
		return nil
	}
	keys := make([]string, 0, len(tokens))
	for k := range tokens {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
