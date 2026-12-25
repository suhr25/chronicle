package wal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func writeSampleRecords(t *testing.T, opts Options, n int) {
	t.Helper()
	w := openTestWAL(t, opts)
	for i := 0; i < n; i++ {
		entry := sampleLog("recover")
		if _, err := w.AppendLog(&entry); err != nil {
			t.Fatalf("AppendLog: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func firstSegmentPath(dir string) string {
	return filepath.Join(dir, segmentName(1))
}

func TestRecoverTruncatedHeader(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	w := openTestWAL(t, opts)
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	path := firstSegmentPath(opts.Dir)
	if err := os.Truncate(path, 8); err != nil {
		t.Fatalf("Truncate: %v", err)
	}

	stats, err := replayAllowTorn(opts.Dir)
	if err != nil {
		t.Fatalf("Replay truncated header: %v", err)
	}
	if !stats.TornTail {
		t.Fatal("replay should report a torn tail for a truncated header")
	}

	reopened := openTestWAL(t, opts)
	if reopened.LastLSN() != 0 {
		t.Fatalf("LastLSN after truncated header = %d, want 0", reopened.LastLSN())
	}
	entry := sampleLog("after header repair")
	lsn, err := reopened.AppendLog(&entry)
	if err != nil {
		t.Fatalf("AppendLog after repair: %v", err)
	}
	if lsn != 1 {
		t.Fatalf("lsn = %d, want 1", lsn)
	}
}

func TestRecoverTruncatedPayload(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	writeSampleRecords(t, opts, 3)

	path := firstSegmentPath(opts.Dir)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if truncErr := os.Truncate(path, info.Size()-3); truncErr != nil {
		t.Fatalf("Truncate: %v", truncErr)
	}

	stats, err := replayAllowTorn(opts.Dir)
	if err != nil {
		t.Fatalf("Replay truncated payload: %v", err)
	}
	if !stats.TornTail || stats.RecordsReplayed != 2 {
		t.Fatalf("replay stats = %+v", stats)
	}

	reopened := openTestWAL(t, opts)
	if reopened.LastLSN() != 2 {
		t.Fatalf("LastLSN = %d, want 2", reopened.LastLSN())
	}
	if reopened.Stats().TornBytesRepaired == 0 {
		t.Fatal("expected torn bytes to be repaired")
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	recs, replayStats := replayAll(t, opts.Dir)
	if replayStats.TornTail || len(recs) != 2 {
		t.Fatalf("after repair replay = %+v recs=%d", replayStats, len(recs))
	}
}

func TestRecoverCorruptedTailChecksum(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	writeSampleRecords(t, opts, 3)

	path := firstSegmentPath(opts.Dir)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	data[len(data)-1] ^= 0xff
	if writeErr := os.WriteFile(path, data, 0o644); writeErr != nil {
		t.Fatalf("WriteFile: %v", writeErr)
	}

	stats, err := replayAllowTorn(opts.Dir)
	if err != nil {
		t.Fatalf("Replay corrupted tail: %v", err)
	}
	if !stats.TornTail || stats.RecordsReplayed != 2 {
		t.Fatalf("replay stats = %+v", stats)
	}

	reopened := openTestWAL(t, opts)
	if reopened.LastLSN() != 2 {
		t.Fatalf("LastLSN = %d, want 2", reopened.LastLSN())
	}
}

func TestMidSegmentCorruption(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	writeSampleRecords(t, opts, 3)

	path := firstSegmentPath(opts.Dir)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(data) <= segmentHeaderSize+8 {
		t.Fatalf("segment too small: %d", len(data))
	}
	data[segmentHeaderSize+6] ^= 0xff
	if writeErr := os.WriteFile(path, data, 0o644); writeErr != nil {
		t.Fatalf("WriteFile: %v", writeErr)
	}

	_, err = replayAllowTorn(opts.Dir)
	if !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("Replay mid-segment error = %v", err)
	}
	if _, err := Open(opts); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("Open mid-segment error = %v", err)
	}
}

func TestSealedSegmentCorruption(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	opts.SegmentSize = 1024
	w := openTestWAL(t, opts)
	for i := 0; i < 40; i++ {
		entry := sampleLog("sealed")
		if _, err := w.AppendLog(&entry); err != nil {
			t.Fatalf("AppendLog: %v", err)
		}
	}
	if w.ActiveSegmentID() < 2 {
		t.Fatalf("expected rotation, active = %d", w.ActiveSegmentID())
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	path := firstSegmentPath(opts.Dir)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	data[len(data)-1] ^= 0xff
	if writeErr := os.WriteFile(path, data, 0o644); writeErr != nil {
		t.Fatalf("WriteFile: %v", writeErr)
	}

	_, err = replayAllowTorn(opts.Dir)
	if !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("Replay sealed corruption = %v", err)
	}
	if _, err := Open(opts); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("Open sealed corruption = %v", err)
	}
}

func TestCorruptSegmentHeader(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	writeSampleRecords(t, opts, 1)

	path := firstSegmentPath(opts.Dir)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	data[0] = 'X'
	if writeErr := os.WriteFile(path, data, 0o644); writeErr != nil {
		t.Fatalf("WriteFile: %v", writeErr)
	}

	_, err = replayAllowTorn(opts.Dir)
	if !errors.Is(err, ErrCorruptSegmentHeader) {
		t.Fatalf("Replay bad header = %v", err)
	}
	if _, err := Open(opts); !errors.Is(err, ErrCorruptSegmentHeader) {
		t.Fatalf("Open bad header = %v", err)
	}
}

func replayAllowTorn(dir string) (ReplayStats, error) {
	return Replay(dir, func(Record) error { return nil })
}
