package wal

import (
	"fmt"
	"os"
)

// Replay reads WAL segments from dir in ascending identifier order and invokes
// fn for every intact record. A torn or partial tail on the final segment is
// reported in ReplayStats and does not fail the call. Corruption in a sealed
// segment or in a non-tail frame returns ErrCorruptRecord or
// ErrCorruptSegmentHeader.
func Replay(dir string, fn func(Record) error) (ReplayStats, error) {
	var stats ReplayStats
	if fn == nil {
		return stats, fmt.Errorf("wal: nil replay callback")
	}
	if dir == "" {
		return stats, fmt.Errorf("%w: dir must not be empty", ErrInvalidOptions)
	}
	if _, err := os.Stat(dir); err != nil {
		return stats, err
	}

	segs, err := listSegments(dir)
	if err != nil {
		return stats, err
	}
	for i, seg := range segs {
		allowTorn := i == len(segs)-1
		out, err := scanSegment(seg.Path, seg.ID, allowTorn, fn)
		if err != nil {
			return stats, err
		}
		stats.SegmentsRead++
		stats.RecordsReplayed += out.Records
		if out.LastLSN > stats.LastLSN {
			stats.LastLSN = out.LastLSN
		}
		if out.Torn {
			stats.TornTail = true
			stats.TruncatedBytes += out.TornBytes
		}
	}
	return stats, nil
}
