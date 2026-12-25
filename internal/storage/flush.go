package storage

import (
	"context"
	"fmt"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/memtable"
	"github.com/suhr25/chronicle/internal/model"
)

// Flush rotates a non-empty active memtable and writes every frozen snapshot
// to an immutable on-disk block.
func (e *Engine) Flush(ctx context.Context) error {
	if err := e.check(ctx); err != nil {
		return err
	}
	return e.flushLocked(ctx, false)
}

func (e *Engine) flushLocked(ctx context.Context, closing bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	e.writeMu.Lock()
	if !closing {
		if err := e.checkOpen(); err != nil {
			e.writeMu.Unlock()
			return err
		}
	}
	active := e.mem.Active()
	if active.LogCount()+active.SpanCount() > 0 {
		e.mem.Rotate()
	}
	frozen := e.mem.Frozen()
	e.writeMu.Unlock()

	for _, snap := range frozen {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := e.flushSnapshot(snap); err != nil {
			return err
		}
	}
	return e.truncateWAL()
}

func (e *Engine) flushSnapshot(snap *memtable.Snapshot) error {
	if snap == nil {
		return nil
	}
	if snap.LogCount == 0 && snap.SpanCount == 0 {
		e.markFlushed(snap.ID, snap.MaxLSN)
		return nil
	}

	logs := snap.Logs()
	spans := snap.Spans()
	meta, err := block.WriteBlock(e.cfg.DataDir, block.WriteInput{
		Logs:            logs,
		Spans:           spans,
		MinLSN:          snap.MinLSN,
		MaxLSN:          snap.MaxLSN,
		CompactionLevel: 0,
		Sources:         []string{"memtable"},
	})
	if err != nil {
		return fmt.Errorf("storage: write block: %w", err)
	}

	dir := blockPath(e.cfg.DataDir, meta.ID)
	reader, err := block.OpenBlock(dir)
	if err != nil {
		return fmt.Errorf("storage: open flushed block: %w", err)
	}
	persistedLogs, err := readAllLogs(reader)
	if err != nil {
		_ = reader.Close()
		return fmt.Errorf("storage: read flushed logs: %w", err)
	}
	persistedSpans, err := readAllSpans(reader)
	if err != nil {
		_ = reader.Close()
		return fmt.Errorf("storage: read flushed spans: %w", err)
	}
	if err = writeBlockIndexes(dir, persistedLogs, persistedSpans); err != nil {
		_ = reader.Close()
		return err
	}
	logsIdx, spansIdx, err := loadOrRebuildIndexes(dir, reader)
	if err != nil {
		_ = reader.Close()
		return err
	}

	live := &liveBlock{
		meta:      reader.Meta(),
		reader:    reader,
		logsIdx:   logsIdx,
		spansIdx:  spansIdx,
		diskBytes: blockDiskBytes(dir, reader.Meta()),
	}

	live.refs.Store(1)
	live.dir = dir

	e.viewMu.Lock()
	e.blocks = append(e.blocks, live)
	e.mem.MarkFlushed(snap.ID)
	if snap.MaxLSN > e.lastFlushedLSN.Load() {
		e.lastFlushedLSN.Store(snap.MaxLSN)
	}
	persistErr := e.persistCatalogLocked()
	e.viewMu.Unlock()
	if persistErr == nil {
		e.flushes.Add(1)
	}
	return persistErr
}

func (e *Engine) markFlushed(id uint64, maxLSN uint64) {
	e.viewMu.Lock()
	e.mem.MarkFlushed(id)
	if maxLSN > e.lastFlushedLSN.Load() {
		e.lastFlushedLSN.Store(maxLSN)
	}
	_ = e.persistCatalogLocked()
	e.viewMu.Unlock()
}

func cloneLogs(in []*model.LogEntry) []model.LogEntry {
	if len(in) == 0 {
		return nil
	}
	out := make([]model.LogEntry, len(in))
	for i, entry := range in {
		out[i] = entry.Clone()
	}
	return out
}

func cloneSpans(in []*model.Span) []model.Span {
	if len(in) == 0 {
		return nil
	}
	out := make([]model.Span, len(in))
	for i, span := range in {
		out[i] = span.Clone()
	}
	return out
}
