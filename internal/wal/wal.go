package wal

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/suhr25/chronicle/internal/codec"
	"github.com/suhr25/chronicle/internal/model"
)

// WAL is a thread-safe, segmented write-ahead log.
type WAL struct {
	mu sync.Mutex

	opts Options

	file   *os.File
	buf    *bufio.Writer
	active uint64
	first  uint64
	size   int64

	lastLSN uint64
	stats   Stats

	payloadBuf []byte
	recordBuf  []byte
	frameBuf   []byte

	closed   bool
	stopSync chan struct{}
	syncWG   sync.WaitGroup
}

// Open creates or recovers a WAL in opts.Dir. Existing segments are discovered
// in identifier order. A torn tail on the active segment is truncated so
// subsequent appends continue from the last intact record.
func Open(opts Options) (*WAL, error) {
	normalized, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(normalized.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("wal: create dir: %w", err)
	}

	w := &WAL{opts: normalized}
	if err := w.recover(); err != nil {
		return nil, err
	}
	if w.opts.SyncPolicy == SyncInterval {
		w.startSyncLoop()
	}
	return w, nil
}

func (w *WAL) recover() error {
	segs, err := listSegments(w.opts.Dir)
	if err != nil {
		return err
	}
	if len(segs) == 0 {
		return w.createSegmentLocked(1)
	}

	var lastLSN uint64
	for i, seg := range segs {
		allowTorn := i == len(segs)-1
		out, scanErr := scanSegment(seg.Path, seg.ID, allowTorn, nil)
		if scanErr != nil {
			return scanErr
		}
		if out.LastLSN > lastLSN {
			lastLSN = out.LastLSN
		}
		if !allowTorn {
			continue
		}
		if out.ShortFile {
			if removeErr := os.Remove(seg.Path); removeErr != nil {
				return fmt.Errorf("wal: remove torn segment: %w", removeErr)
			}
			if syncErr := syncDir(w.opts.Dir); syncErr != nil {
				return fmt.Errorf("wal: sync dir after torn segment removal: %w", syncErr)
			}
			w.stats.TornBytesRepaired += out.TornBytes
			break
		}
		if out.Torn {
			if truncErr := truncateSegment(seg.Path, out.GoodOffset); truncErr != nil {
				return truncErr
			}
			w.stats.TornBytesRepaired += out.TornBytes
		}
	}

	segs, err = listSegments(w.opts.Dir)
	if err != nil {
		return err
	}
	if len(segs) == 0 {
		w.lastLSN = lastLSN
		return w.createSegmentLocked(1)
	}

	last := segs[len(segs)-1]
	if err := w.openActiveLocked(last.ID); err != nil {
		return err
	}
	w.first = segs[0].ID
	w.lastLSN = lastLSN
	w.stats.FirstSegmentID = w.first
	w.stats.ActiveSegmentID = w.active
	w.stats.LastLSN = w.lastLSN
	w.stats.SegmentCount = len(segs)
	return nil
}

func truncateSegment(path string, offset int64) error {
	if err := os.Truncate(path, offset); err != nil {
		return fmt.Errorf("wal: truncate torn tail: %w", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("wal: reopen truncated segment: %w", err)
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return fmt.Errorf("wal: sync truncated segment: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("wal: close truncated segment: %w", closeErr)
	}
	return nil
}

func (w *WAL) createSegmentLocked(id uint64) error {
	path := segmentPath(w.opts.Dir, id)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("wal: create segment %d: %w", id, err)
	}
	header := encodeSegmentHeader(segmentHeader{
		Version:         segmentVersion,
		SegmentID:       id,
		CreatedUnixNano: time.Now().UnixNano(),
	})
	if _, err := f.Write(header); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return fmt.Errorf("wal: write segment header: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("wal: sync segment header: %w", err)
	}
	if err := syncDir(w.opts.Dir); err != nil {
		_ = f.Close()
		return fmt.Errorf("wal: sync dir after segment create: %w", err)
	}

	w.file = f
	w.buf = bufio.NewWriterSize(f, w.opts.BufferSize)
	w.active = id
	if w.first == 0 {
		w.first = id
	}
	w.size = segmentHeaderSize
	w.stats.ActiveSegmentID = id
	w.stats.FirstSegmentID = w.first
	w.stats.SegmentCount = int(id-w.first) + 1
	return nil
}

func (w *WAL) openActiveLocked(id uint64) error {
	path := segmentPath(w.opts.Dir, id)
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("wal: open active segment %d: %w", id, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("wal: stat active segment: %w", err)
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return fmt.Errorf("wal: seek active segment: %w", err)
	}
	w.file = f
	w.buf = bufio.NewWriterSize(f, w.opts.BufferSize)
	w.active = id
	w.size = info.Size()
	return nil
}

func (w *WAL) startSyncLoop() {
	w.stopSync = make(chan struct{})
	w.syncWG.Add(1)
	go func() {
		defer w.syncWG.Done()
		ticker := time.NewTicker(w.opts.SyncInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				_ = w.Sync()
			case <-w.stopSync:
				return
			}
		}
	}()
}

// AppendLog writes entry to the WAL and returns its assigned LSN.
func (w *WAL) AppendLog(entry *model.LogEntry) (uint64, error) {
	if entry == nil {
		return 0, fmt.Errorf("wal: nil log entry")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.ensureOpenLocked(); err != nil {
		return 0, err
	}
	w.payloadBuf = codec.AppendLogEntry(w.payloadBuf[:0], *entry)
	lsn, err := w.appendLocked(RecordTypeLog, w.payloadBuf)
	if err != nil {
		return 0, err
	}
	if w.opts.SyncPolicy == SyncAlways {
		if err := w.syncLocked(); err != nil {
			return 0, err
		}
	}
	return lsn, nil
}

// AppendSpan writes span to the WAL and returns its assigned LSN.
func (w *WAL) AppendSpan(span *model.Span) (uint64, error) {
	if span == nil {
		return 0, fmt.Errorf("wal: nil span")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.ensureOpenLocked(); err != nil {
		return 0, err
	}
	w.payloadBuf = codec.AppendSpan(w.payloadBuf[:0], *span)
	lsn, err := w.appendLocked(RecordTypeSpan, w.payloadBuf)
	if err != nil {
		return 0, err
	}
	if w.opts.SyncPolicy == SyncAlways {
		if err := w.syncLocked(); err != nil {
			return 0, err
		}
	}
	return lsn, nil
}

// AppendBatch writes logs followed by spans and returns the last assigned LSN.
// An empty batch returns the current last LSN without writing a record.
func (w *WAL) AppendBatch(logs []*model.LogEntry, spans []*model.Span) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.ensureOpenLocked(); err != nil {
		return 0, err
	}
	if len(logs) == 0 && len(spans) == 0 {
		return w.lastLSN, nil
	}

	var last uint64
	for i, entry := range logs {
		if entry == nil {
			return 0, fmt.Errorf("wal: nil log entry at index %d", i)
		}
		w.payloadBuf = codec.AppendLogEntry(w.payloadBuf[:0], *entry)
		lsn, err := w.appendLocked(RecordTypeLog, w.payloadBuf)
		if err != nil {
			return 0, err
		}
		last = lsn
	}
	for i, span := range spans {
		if span == nil {
			return 0, fmt.Errorf("wal: nil span at index %d", i)
		}
		w.payloadBuf = codec.AppendSpan(w.payloadBuf[:0], *span)
		lsn, err := w.appendLocked(RecordTypeSpan, w.payloadBuf)
		if err != nil {
			return 0, err
		}
		last = lsn
	}
	if w.opts.SyncPolicy == SyncAlways {
		if err := w.syncLocked(); err != nil {
			return 0, err
		}
	}
	return last, nil
}

func (w *WAL) appendLocked(typ RecordType, body []byte) (uint64, error) {
	if w.size >= w.opts.SegmentSize {
		if err := w.rotateLocked(); err != nil {
			return 0, err
		}
	}

	lsn := w.lastLSN + 1
	w.recordBuf = appendRecordPayload(w.recordBuf[:0], lsn, typ, body)
	w.frameBuf = codec.EncodeFrame(w.frameBuf[:0], w.recordBuf)
	if _, err := w.buf.Write(w.frameBuf); err != nil {
		return 0, fmt.Errorf("wal: append record: %w", err)
	}
	w.size += int64(len(w.frameBuf))
	w.lastLSN = lsn
	w.stats.LastLSN = lsn
	w.stats.BytesWritten += uint64(len(w.frameBuf))
	w.stats.RecordsAppended++
	return lsn, nil
}

// Sync flushes buffered data and fsyncs the active segment.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.ensureOpenLocked(); err != nil {
		return err
	}
	return w.syncLocked()
}

func (w *WAL) syncLocked() error {
	if err := w.buf.Flush(); err != nil {
		return fmt.Errorf("wal: flush: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("wal: sync: %w", err)
	}
	w.stats.SyncCount++
	return nil
}

// Rotate seals the active segment and opens the next segment identifier.
// Rotation is a no-op when the active segment contains only a header.
func (w *WAL) Rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.ensureOpenLocked(); err != nil {
		return err
	}
	return w.rotateLocked()
}

func (w *WAL) rotateLocked() error {
	if w.size <= segmentHeaderSize {
		return nil
	}
	if err := w.syncLocked(); err != nil {
		return err
	}
	if err := w.file.Close(); err != nil {
		return fmt.Errorf("wal: close sealed segment: %w", err)
	}
	w.file = nil
	w.buf = nil
	next := w.active + 1
	if err := w.createSegmentLocked(next); err != nil {
		return err
	}
	w.stats.RotateCount++
	return nil
}

// TruncateBefore removes sealed segments whose identifiers are strictly less
// than segmentID. The active segment is never removed.
func (w *WAL) TruncateBefore(segmentID uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.ensureOpenLocked(); err != nil {
		return err
	}
	if err := w.buf.Flush(); err != nil {
		return fmt.Errorf("wal: flush before truncate: %w", err)
	}

	segs, err := listSegments(w.opts.Dir)
	if err != nil {
		return err
	}
	removed := false
	for _, seg := range segs {
		if seg.ID >= segmentID || seg.ID == w.active {
			continue
		}
		if removeErr := os.Remove(seg.Path); removeErr != nil {
			return fmt.Errorf("wal: remove segment %d: %w", seg.ID, removeErr)
		}
		removed = true
	}
	if removed {
		if syncErr := syncDir(w.opts.Dir); syncErr != nil {
			return fmt.Errorf("wal: sync dir after truncate: %w", syncErr)
		}
	}

	segs, err = listSegments(w.opts.Dir)
	if err != nil {
		return err
	}
	if len(segs) == 0 {
		return fmt.Errorf("%w: truncate removed every segment", ErrCorruptSegmentHeader)
	}
	w.first = segs[0].ID
	w.stats.FirstSegmentID = w.first
	w.stats.SegmentCount = len(segs)
	return nil
}

// ActiveSegmentID returns the identifier of the segment currently accepting writes.
func (w *WAL) ActiveSegmentID() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.active
}

// LastLSN returns the highest LSN assigned by this WAL. It is zero when no
// records have been written.
func (w *WAL) LastLSN() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastLSN
}

// Stats returns a snapshot of WAL counters.
func (w *WAL) Stats() Stats {
	w.mu.Lock()
	defer w.mu.Unlock()
	stats := w.stats
	stats.ActiveSegmentID = w.active
	stats.FirstSegmentID = w.first
	stats.LastLSN = w.lastLSN
	return stats
}

// SizeBytes returns the current on-disk WAL size, including buffered bytes on
// the active segment. SizeBytes is safe for concurrent use.
func (w *WAL) SizeBytes() int64 {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	segs, err := listSegments(w.opts.Dir)
	if err != nil {
		return w.size
	}
	var total int64
	for _, seg := range segs {
		if seg.ID == w.active && !w.closed {
			total += w.size
			continue
		}
		info, statErr := os.Stat(seg.Path)
		if statErr != nil {
			continue
		}
		total += info.Size()
	}
	if total == 0 {
		return w.size
	}
	return total
}

// Close flushes and syncs the active segment, stops the background sync loop,
// and releases file handles. Close is idempotent.
func (w *WAL) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	stop := w.stopSync
	w.mu.Unlock()

	if stop != nil {
		close(stop)
		w.syncWG.Wait()
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	syncErr := w.syncLocked()
	closeErr := w.file.Close()
	w.file = nil
	w.buf = nil
	if syncErr != nil {
		return syncErr
	}
	if closeErr != nil {
		return fmt.Errorf("wal: close: %w", closeErr)
	}
	return nil
}

func (w *WAL) ensureOpenLocked() error {
	if w.closed || w.file == nil || w.buf == nil {
		return ErrWALClosed
	}
	return nil
}
