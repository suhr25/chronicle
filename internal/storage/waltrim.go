package storage

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/suhr25/chronicle/internal/codec"
)

const walHeaderSize = 32

type walSegment struct {
	id   uint64
	path string
}

func (e *Engine) truncateWAL() error {
	flushed := e.lastFlushedLSN.Load()
	if flushed == 0 || e.wal == nil {
		return nil
	}
	if err := e.wal.Rotate(); err != nil {
		return fmt.Errorf("storage: rotate wal before truncate: %w", err)
	}

	segs, err := listWALSegments(walDir(e.cfg.DataDir))
	if err != nil {
		return err
	}
	active := e.wal.ActiveSegmentID()
	walLast := e.wal.LastLSN()

	var truncateBefore uint64
	for _, seg := range segs {
		if seg.id >= active {
			break
		}
		last, scanErr := segmentLastLSN(seg.path)
		if scanErr != nil {
			return scanErr
		}
		if last == 0 || last > flushed {
			break
		}
		// Keep the segment that still carries the WAL's last LSN so a later
		// Open can recover the monotonic sequence after truncation.
		if walLast > 0 && last >= walLast {
			break
		}
		truncateBefore = seg.id + 1
	}
	if truncateBefore == 0 {
		return nil
	}
	if err := e.wal.TruncateBefore(truncateBefore); err != nil {
		return fmt.Errorf("storage: truncate wal: %w", err)
	}
	return nil
}

func listWALSegments(dir string) ([]walSegment, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("storage: read wal dir: %w", err)
	}
	segs := make([]walSegment, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		id, ok := parseWALSegmentName(entry.Name())
		if !ok {
			continue
		}
		segs = append(segs, walSegment{
			id:   id,
			path: filepath.Join(dir, entry.Name()),
		})
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].id < segs[j].id })
	return segs, nil
}

func parseWALSegmentName(name string) (uint64, bool) {
	if len(name) != 24 || !strings.HasSuffix(name, ".wal") {
		return 0, false
	}
	id, err := strconv.ParseUint(name[:20], 10, 64)
	if err != nil || id == 0 {
		return 0, false
	}
	return id, true
}

func segmentLastLSN(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("storage: read wal segment: %w", err)
	}
	if len(data) < walHeaderSize {
		return 0, nil
	}
	off := walHeaderSize
	var last uint64
	for off < len(data) {
		payload, rest, frameErr := codec.DecodeFrame(data[off:])
		if frameErr != nil {
			return last, fmt.Errorf("storage: scan wal segment %s: %w", path, frameErr)
		}
		if len(payload) < 8 {
			return last, fmt.Errorf("storage: truncated wal record in %s", path)
		}
		last = binary.LittleEndian.Uint64(payload[:8])
		off += len(data[off:]) - len(rest)
	}
	return last, nil
}
