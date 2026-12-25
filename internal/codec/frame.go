package codec

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
)

const (
	frameMagic0    = 'C'
	frameMagic1    = 'H'
	frameMagic2    = 'R'
	frameMagic3    = 'N'
	frameHeaderMin = 4 + 1 + 1 + 4 // magic + version + min varint + crc
	// FrameVersion is the current checksummed frame format version.
	FrameVersion = 1
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// ChecksumCRC32C returns the Castagnoli CRC32 of b.
func ChecksumCRC32C(b []byte) uint32 {
	return crc32.Checksum(b, crc32cTable)
}

// EncodeFrame appends a versioned, CRC32C-checksummed frame containing payload
// to dst and returns the extended buffer.
//
// Layout:
//
//	magic "CHRN" | version u8 | payload length uvarint | payload | crc32c u32le
//
// The checksum covers every byte preceding the CRC field.
func EncodeFrame(dst, payload []byte) []byte {
	start := len(dst)
	dst = append(dst, frameMagic0, frameMagic1, frameMagic2, frameMagic3)
	dst = append(dst, FrameVersion)
	dst = appendUvarint(dst, uint64(len(payload)))
	dst = append(dst, payload...)
	sum := ChecksumCRC32C(dst[start:])
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], sum)
	return append(dst, crc[:]...)
}

// DecodeFrame parses a single frame from src. payload aliases src. rest is the
// unused suffix after the frame.
func DecodeFrame(src []byte) (payload, rest []byte, err error) {
	if len(src) < frameHeaderMin {
		return nil, nil, ErrTruncated
	}
	if src[0] != frameMagic0 || src[1] != frameMagic1 || src[2] != frameMagic2 || src[3] != frameMagic3 {
		return nil, nil, fmt.Errorf("%w: bad magic", ErrCorruptFrame)
	}
	if src[4] != FrameVersion {
		return nil, nil, fmt.Errorf("%w: frame version %d", ErrUnsupportedVersion, src[4])
	}

	plen, n, err := consumeUvarint(src[5:])
	if err != nil {
		return nil, nil, err
	}
	if plen > uint64(math.MaxInt) {
		return nil, nil, fmt.Errorf("%w: payload length overflow", ErrCorruptFrame)
	}

	headerLen := 5 + n
	payloadLen := int(plen)
	total := headerLen + payloadLen + 4
	if total < headerLen { // overflow
		return nil, nil, fmt.Errorf("%w: frame length overflow", ErrCorruptFrame)
	}
	if len(src) < total {
		return nil, nil, ErrTruncated
	}

	frame := src[:total]
	want := binary.LittleEndian.Uint32(frame[total-4:])
	got := ChecksumCRC32C(frame[:total-4])
	if got != want {
		return nil, nil, ErrChecksumMismatch
	}
	return frame[headerLen : headerLen+payloadLen], src[total:], nil
}
