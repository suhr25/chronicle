package storage

import (
	"context"
	"fmt"

	"github.com/suhr25/chronicle/internal/model"
)

// AppendLog writes a single log entry.
func (e *Engine) AppendLog(ctx context.Context, entry model.LogEntry) error {
	return e.AppendLogs(ctx, []model.LogEntry{entry})
}

// AppendSpan writes a single span.
func (e *Engine) AppendSpan(ctx context.Context, span model.Span) error {
	return e.AppendSpans(ctx, []model.Span{span})
}

// AppendLogs durably appends entries to the WAL and then inserts them into the
// active memtable. Each record is assigned a monotonic LSN.
func (e *Engine) AppendLogs(ctx context.Context, entries []model.LogEntry) error {
	if err := e.check(ctx); err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	for i := range entries {
		if err := entries[i].Validate(); err != nil {
			return fmt.Errorf("%w: log %d: %w", ErrInvalidRecord, i, err)
		}
	}

	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	if err := e.checkOpen(); err != nil {
		return err
	}
	for i := range entries {
		entry := entries[i]
		lsn, err := e.wal.AppendLog(&entry)
		if err != nil {
			return fmt.Errorf("storage: wal append log: %w", err)
		}
		if err := e.mem.InsertLog(&entry, lsn); err != nil {
			return fmt.Errorf("storage: memtable insert log: %w", err)
		}
	}
	e.maybeFlushLocked()
	return nil
}

// AppendSpans durably appends spans to the WAL and then inserts them into the
// active memtable. Each record is assigned a monotonic LSN.
func (e *Engine) AppendSpans(ctx context.Context, spans []model.Span) error {
	if err := e.check(ctx); err != nil {
		return err
	}
	if len(spans) == 0 {
		return nil
	}
	for i := range spans {
		if err := spans[i].Validate(); err != nil {
			return fmt.Errorf("%w: span %d: %w", ErrInvalidRecord, i, err)
		}
	}

	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	if err := e.checkOpen(); err != nil {
		return err
	}
	for i := range spans {
		span := spans[i]
		lsn, err := e.wal.AppendSpan(&span)
		if err != nil {
			return fmt.Errorf("storage: wal append span: %w", err)
		}
		if err := e.mem.InsertSpan(&span, lsn); err != nil {
			return fmt.Errorf("storage: memtable insert span: %w", err)
		}
	}
	e.maybeFlushLocked()
	return nil
}
