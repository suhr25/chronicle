package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/suhr25/chronicle/internal/codec"
)

var errTruncatedHeader = errors.New("truncated wal segment header")

type segmentFile struct {
	ID   uint64
	Name string
	Path string
}

type scanOutcome struct {
	Header     segmentHeader
	LastLSN    uint64
	Records    int
	GoodOffset int64
	Torn       bool
	TornBytes  int64
	ShortFile  bool
}

func segmentName(id uint64) string {
	return fmt.Sprintf("%020d.wal", id)
}

func segmentPath(dir string, id uint64) string {
	return filepath.Join(dir, segmentName(id))
}

func parseSegmentName(name string) (uint64, bool) {
	if len(name) != 24 || !strings.HasSuffix(name, ".wal") {
		return 0, false
	}
	id, err := strconv.ParseUint(name[:20], 10, 64)
	if err != nil || id == 0 {
		return 0, false
	}
	if segmentName(id) != name {
		return 0, false
	}
	return id, true
}

func listSegments(dir string) ([]segmentFile, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	segs := make([]segmentFile, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		id, ok := parseSegmentName(entry.Name())
		if !ok {
			continue
		}
		segs = append(segs, segmentFile{
			ID:   id,
			Name: entry.Name(),
			Path: filepath.Join(dir, entry.Name()),
		})
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].ID < segs[j].ID })
	for i := 1; i < len(segs); i++ {
		if segs[i].ID != segs[i-1].ID+1 {
			return nil, fmt.Errorf("%w: missing segment between %d and %d", ErrCorruptSegmentHeader, segs[i-1].ID, segs[i].ID)
		}
	}
	return segs, nil
}

func scanSegment(path string, expectID uint64, allowTorn bool, fn func(Record) error) (scanOutcome, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return scanOutcome{}, err
	}
	return scanSegmentBytes(data, path, expectID, allowTorn, fn)
}

func scanSegmentBytes(data []byte, path string, expectID uint64, allowTorn bool, fn func(Record) error) (scanOutcome, error) {
	out := scanOutcome{GoodOffset: 0}
	if len(data) < segmentHeaderSize {
		if allowTorn {
			out.Torn = true
			out.ShortFile = true
			out.TornBytes = int64(len(data))
			return out, nil
		}
		return out, fmt.Errorf("%w: truncated header in %s", ErrCorruptSegmentHeader, path)
	}

	header, err := decodeSegmentHeader(data[:segmentHeaderSize])
	if err != nil {
		return out, fmt.Errorf("%w: %s", err, path)
	}
	if header.SegmentID != expectID {
		return out, fmt.Errorf("%w: header id %d does not match file id %d", ErrCorruptSegmentHeader, header.SegmentID, expectID)
	}
	out.Header = header
	out.GoodOffset = segmentHeaderSize

	off := segmentHeaderSize
	var prevLSN uint64
	for off < len(data) {
		payload, rest, frameErr := codec.DecodeFrame(data[off:])
		if frameErr != nil {
			return finishTornOrCorrupt(out, data, off, allowTorn, path, frameErr)
		}
		rec, recErr := decodeRecord(payload)
		if recErr != nil {
			return finishTornOrCorrupt(out, data, off, allowTorn, path, recErr)
		}
		if rec.LSN <= prevLSN {
			return finishTornOrCorrupt(out, data, off, allowTorn, path, fmt.Errorf("%w: non-monotonic lsn %d", ErrCorruptRecord, rec.LSN))
		}
		if fn != nil {
			if err := fn(rec); err != nil {
				return out, err
			}
		}
		consumed := len(data[off:]) - len(rest)
		off += consumed
		prevLSN = rec.LSN
		out.LastLSN = rec.LSN
		out.Records++
		out.GoodOffset = int64(off)
	}
	return out, nil
}

func finishTornOrCorrupt(out scanOutcome, data []byte, off int, allowTorn bool, path string, cause error) (scanOutcome, error) {
	if allowTorn && !hasValidFrameAfter(data, off) {
		out.Torn = true
		out.TornBytes = int64(len(data) - off)
		out.GoodOffset = int64(off)
		return out, nil
	}
	return out, fmt.Errorf("%w: %s: %w", ErrCorruptRecord, path, cause)
}

func hasValidFrameAfter(data []byte, from int) bool {
	start := from + 1
	if start < 0 {
		start = 0
	}
	for i := start; i+4 <= len(data); i++ {
		if data[i] != 'C' || data[i+1] != 'H' || data[i+2] != 'R' || data[i+3] != 'N' {
			continue
		}
		payload, _, err := codec.DecodeFrame(data[i:])
		if err != nil {
			continue
		}
		if _, err := decodeRecord(payload); err == nil {
			return true
		}
	}
	return false
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
