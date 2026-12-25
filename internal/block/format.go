package block

import (
	"encoding/binary"
	"fmt"
	"sort"

	"github.com/suhr25/chronicle/internal/codec"
	"github.com/suhr25/chronicle/internal/model"
)

const (
	blockMagic0 = 'C'
	blockMagic1 = 'H'
	blockMagic2 = 'R'
	blockMagic3 = 'B'
	blockMagic4 = 'L'
	blockMagic5 = 'K'
	blockMagic6 = 0x00
	blockMagic7 = 0x01

	indexMagic0 = 'C'
	indexMagic1 = 'H'
	indexMagic2 = 'R'
	indexMagic3 = 'T'
	indexMagic4 = 'I'
	indexMagic5 = 'X'
	indexMagic6 = 0x00
	indexMagic7 = 0x01

	codecZstd = 1

	blockHeaderSize   = 8 + 1 + 4 + 4 // magic + codec + chunk count + crc
	chunkDirEntrySize = 8 + 8 + 8 + 4 + 4 + 4
	indexHeaderSize   = 8 + 1 + 4
)

type chunkIndex struct {
	MinTime         int64
	MaxTime         int64
	FileOffset      uint64
	CompressedSize  uint32
	RecordCount     uint32
	UncompressedCRC uint32
}

type blkFile struct {
	Codec  uint8
	Chunks []chunkIndex
	Data   []byte
}

func encodeBlockFile(chunks []encodedChunk) []byte {
	dirSize := len(chunks) * chunkDirEntrySize
	headerAndDir := blockHeaderSize + dirSize + 4
	total := headerAndDir
	for _, ch := range chunks {
		total += len(ch.Compressed)
	}

	buf := make([]byte, 0, total)
	buf = append(buf, blockMagic0, blockMagic1, blockMagic2, blockMagic3, blockMagic4, blockMagic5, blockMagic6, blockMagic7)
	buf = append(buf, codecZstd)
	buf = appendUint32(buf, uint32(len(chunks)))
	headerCRC := codec.ChecksumCRC32C(buf)
	buf = appendUint32(buf, headerCRC)

	offset := uint64(headerAndDir)
	dirStart := len(buf)
	for _, ch := range chunks {
		buf = appendInt64(buf, ch.MinTime)
		buf = appendInt64(buf, ch.MaxTime)
		buf = appendUint64(buf, offset)
		buf = appendUint32(buf, uint32(len(ch.Compressed)))
		buf = appendUint32(buf, uint32(ch.RecordCount))
		buf = appendUint32(buf, ch.UncompressedCRC)
		offset += uint64(len(ch.Compressed))
	}
	dirCRC := codec.ChecksumCRC32C(buf[dirStart:])
	buf = appendUint32(buf, dirCRC)
	for _, ch := range chunks {
		buf = append(buf, ch.Compressed...)
	}
	return buf
}

func decodeBlockFile(data []byte) (blkFile, error) {
	var out blkFile
	if len(data) < blockHeaderSize {
		return out, fmt.Errorf("%w: truncated block header", ErrCorruptBlock)
	}
	if data[0] != blockMagic0 || data[1] != blockMagic1 || data[2] != blockMagic2 || data[3] != blockMagic3 ||
		data[4] != blockMagic4 || data[5] != blockMagic5 || data[6] != blockMagic6 || data[7] != blockMagic7 {
		return out, fmt.Errorf("%w: bad block magic", ErrCorruptBlock)
	}
	if data[8] != codecZstd {
		return out, fmt.Errorf("%w: unsupported codec %d", ErrInvalidBlock, data[8])
	}
	wantHeader := binary.LittleEndian.Uint32(data[13:17])
	gotHeader := codec.ChecksumCRC32C(data[:13])
	if gotHeader != wantHeader {
		return out, fmt.Errorf("%w: header checksum mismatch", ErrCorruptBlock)
	}

	chunkCount := binary.LittleEndian.Uint32(data[9:13])
	dirBytes := int(chunkCount) * chunkDirEntrySize
	dirEnd := blockHeaderSize + dirBytes
	if dirEnd+4 < dirEnd || len(data) < dirEnd+4 {
		return out, fmt.Errorf("%w: truncated chunk directory", ErrCorruptBlock)
	}
	wantDir := binary.LittleEndian.Uint32(data[dirEnd : dirEnd+4])
	gotDir := codec.ChecksumCRC32C(data[blockHeaderSize:dirEnd])
	if gotDir != wantDir {
		return out, fmt.Errorf("%w: chunk directory checksum mismatch", ErrCorruptBlock)
	}

	chunks := make([]chunkIndex, 0, chunkCount)
	off := blockHeaderSize
	payloadStart := uint64(dirEnd + 4)
	for i := 0; i < int(chunkCount); i++ {
		var ch chunkIndex
		ch.MinTime = int64(binary.LittleEndian.Uint64(data[off : off+8]))
		ch.MaxTime = int64(binary.LittleEndian.Uint64(data[off+8 : off+16]))
		ch.FileOffset = binary.LittleEndian.Uint64(data[off+16 : off+24])
		ch.CompressedSize = binary.LittleEndian.Uint32(data[off+24 : off+28])
		ch.RecordCount = binary.LittleEndian.Uint32(data[off+28 : off+32])
		ch.UncompressedCRC = binary.LittleEndian.Uint32(data[off+32 : off+36])
		off += chunkDirEntrySize

		if ch.MaxTime < ch.MinTime {
			return out, fmt.Errorf("%w: inverted chunk time range", ErrCorruptBlock)
		}
		if ch.RecordCount == 0 {
			return out, fmt.Errorf("%w: empty chunk", ErrCorruptBlock)
		}
		end := ch.FileOffset + uint64(ch.CompressedSize)
		if ch.FileOffset < payloadStart || end < ch.FileOffset || end > uint64(len(data)) {
			return out, fmt.Errorf("%w: chunk %d payload out of range", ErrCorruptBlock, i)
		}
		chunks = append(chunks, ch)
	}

	out.Codec = data[8]
	out.Chunks = chunks
	out.Data = data
	return out, nil
}

func encodeTraceIndex(index map[model.TraceID][]uint32) []byte {
	ids := make([]model.TraceID, 0, len(index))
	for id := range index {
		ids = append(ids, id)
	}
	sortTraceIDs(ids)

	buf := make([]byte, 0, indexHeaderSize+len(ids)*24+4)
	buf = append(buf, indexMagic0, indexMagic1, indexMagic2, indexMagic3, indexMagic4, indexMagic5, indexMagic6, indexMagic7)
	buf = append(buf, FormatVersion)
	buf = appendUint32(buf, uint32(len(ids)))
	for _, id := range ids {
		chunks := index[id]
		buf = append(buf, id[:]...)
		buf = appendUint32(buf, uint32(len(chunks)))
		for _, idx := range chunks {
			buf = appendUint32(buf, idx)
		}
	}
	sum := codec.ChecksumCRC32C(buf)
	return appendUint32(buf, sum)
}

func decodeTraceIndex(data []byte) (map[model.TraceID][]uint32, error) {
	if len(data) < indexHeaderSize+4 {
		return nil, fmt.Errorf("%w: truncated trace index", ErrCorruptBlock)
	}
	if data[0] != indexMagic0 || data[1] != indexMagic1 || data[2] != indexMagic2 || data[3] != indexMagic3 ||
		data[4] != indexMagic4 || data[5] != indexMagic5 || data[6] != indexMagic6 || data[7] != indexMagic7 {
		return nil, fmt.Errorf("%w: bad trace index magic", ErrCorruptBlock)
	}
	if data[8] != FormatVersion {
		return nil, fmt.Errorf("%w: trace index version %d", ErrInvalidBlock, data[8])
	}
	want := binary.LittleEndian.Uint32(data[len(data)-4:])
	got := codec.ChecksumCRC32C(data[:len(data)-4])
	if got != want {
		return nil, fmt.Errorf("%w: trace index checksum mismatch", ErrCorruptBlock)
	}

	count := binary.LittleEndian.Uint32(data[9:13])
	off := indexHeaderSize
	out := make(map[model.TraceID][]uint32, count)
	body := data[:len(data)-4]
	for i := 0; i < int(count); i++ {
		raw, n, err := consumeBytes(body[off:], 16)
		if err != nil {
			return nil, err
		}
		off += n
		var id model.TraceID
		copy(id[:], raw)
		nchunks, n, err := consumeUint32(body[off:])
		if err != nil {
			return nil, err
		}
		off += n
		if nchunks > 1<<20 {
			return nil, fmt.Errorf("%w: trace chunk count overflow", ErrCorruptBlock)
		}
		chunks := make([]uint32, nchunks)
		for j := 0; j < int(nchunks); j++ {
			idx, m, err := consumeUint32(body[off:])
			if err != nil {
				return nil, err
			}
			off += m
			chunks[j] = idx
		}
		out[id] = chunks
	}
	if off != len(body) {
		return nil, fmt.Errorf("%w: trailing trace index bytes", ErrCorruptBlock)
	}
	return out, nil
}

func sortTraceIDs(ids []model.TraceID) {
	sort.Slice(ids, func(i, j int) bool {
		return compareTraceID(ids[i], ids[j]) < 0
	})
}

func compareTraceID(a, b model.TraceID) int {
	for i := 0; i < 16; i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}

func chunkOverlaps(ch chunkIndex, minTime, maxTime int64) bool {
	if minTime > 0 && ch.MaxTime < minTime {
		return false
	}
	if maxTime > 0 && ch.MinTime > maxTime {
		return false
	}
	return true
}

func timeInRange(ts, minTime, maxTime int64) bool {
	if minTime > 0 && ts < minTime {
		return false
	}
	if maxTime > 0 && ts > maxTime {
		return false
	}
	return true
}
