package wal

import (
	"encoding/binary"
	"fmt"

	"github.com/suhr25/chronicle/internal/codec"
)

const (
	segmentMagic0     = 'C'
	segmentMagic1     = 'W'
	segmentMagic2     = 'A'
	segmentMagic3     = 'L'
	segmentVersion    = 1
	segmentHeaderSize = 32
	segmentCRCOffset  = 24
)

type segmentHeader struct {
	Version         uint8
	SegmentID       uint64
	CreatedUnixNano int64
}

func encodeSegmentHeader(h segmentHeader) []byte {
	buf := make([]byte, segmentHeaderSize)
	buf[0] = segmentMagic0
	buf[1] = segmentMagic1
	buf[2] = segmentMagic2
	buf[3] = segmentMagic3
	buf[4] = segmentVersion
	binary.LittleEndian.PutUint64(buf[8:16], h.SegmentID)
	binary.LittleEndian.PutUint64(buf[16:24], uint64(h.CreatedUnixNano))
	sum := codec.ChecksumCRC32C(buf[:segmentCRCOffset])
	binary.LittleEndian.PutUint32(buf[segmentCRCOffset:segmentCRCOffset+4], sum)
	return buf
}

func decodeSegmentHeader(buf []byte) (segmentHeader, error) {
	var h segmentHeader
	if len(buf) < segmentHeaderSize {
		return h, errTruncatedHeader
	}
	if buf[0] != segmentMagic0 || buf[1] != segmentMagic1 || buf[2] != segmentMagic2 || buf[3] != segmentMagic3 {
		return h, fmt.Errorf("%w: bad magic", ErrCorruptSegmentHeader)
	}
	if buf[4] != segmentVersion {
		return h, fmt.Errorf("%w: version %d", ErrCorruptSegmentHeader, buf[4])
	}
	want := binary.LittleEndian.Uint32(buf[segmentCRCOffset : segmentCRCOffset+4])
	got := codec.ChecksumCRC32C(buf[:segmentCRCOffset])
	if got != want {
		return h, fmt.Errorf("%w: header checksum mismatch", ErrCorruptSegmentHeader)
	}
	h.Version = buf[4]
	h.SegmentID = binary.LittleEndian.Uint64(buf[8:16])
	h.CreatedUnixNano = int64(binary.LittleEndian.Uint64(buf[16:24]))
	if h.SegmentID == 0 {
		return h, fmt.Errorf("%w: zero segment id", ErrCorruptSegmentHeader)
	}
	return h, nil
}
