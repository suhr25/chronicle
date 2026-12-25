package storage

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/suhr25/chronicle/internal/compaction"
	"github.com/suhr25/chronicle/internal/memtable"
	"github.com/suhr25/chronicle/internal/wal"
)

// Engine coordinates WAL durability, memtable buffering, block persistence,
// crash recovery, and unified queries.
type Engine struct {
	cfg Config

	writeMu   sync.Mutex
	flushMu   sync.Mutex
	compactMu sync.Mutex
	viewMu    sync.RWMutex

	wal *wal.WAL
	mem *memtable.Manager

	blocks []*liveBlock

	lastFlushedLSN atomic.Uint64
	flushes        atomic.Uint64
	closed         atomic.Bool
	compactStats   compaction.Stats

	flushCh chan struct{}
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

// Open creates or recovers an Engine using cfg.
func Open(cfg Config) (*Engine, error) {
	normalized, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(normalized.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("storage: create data dir: %w", err)
	}
	if err = os.MkdirAll(blocksRoot(normalized.DataDir), 0o755); err != nil {
		return nil, fmt.Errorf("storage: create blocks dir: %w", err)
	}

	mem, err := memtable.NewManager(memtable.Options{
		ShardCount: normalized.ShardCount,
		MaxBytes:   normalized.FlushThreshold,
		MaxAge:     maxAge(normalized.FlushInterval),
	})
	if err != nil {
		return nil, fmt.Errorf("storage: memtable: %w", err)
	}

	e := &Engine{
		cfg:     normalized,
		mem:     mem,
		flushCh: make(chan struct{}, 1),
		stopCh:  make(chan struct{}),
	}

	if err := e.recover(); err != nil {
		_ = e.closeBlocks()
		if e.wal != nil {
			_ = e.wal.Close()
		}
		return nil, err
	}

	e.wg.Add(1)
	go e.flushLoop()
	if normalized.CompactionInterval > 0 || normalized.RetentionTTL > 0 {
		e.wg.Add(1)
		go e.maintenanceLoop()
	}
	return e, nil
}

func maxAge(interval time.Duration) time.Duration {
	if interval < 0 {
		return 0
	}
	return interval
}

func (e *Engine) flushLoop() {
	defer e.wg.Done()

	var ticker *time.Ticker
	var tickC <-chan time.Time
	if e.cfg.FlushInterval > 0 {
		ticker = time.NewTicker(e.cfg.FlushInterval)
		defer ticker.Stop()
		tickC = ticker.C
	}

	for {
		select {
		case <-e.stopCh:
			return
		case <-e.flushCh:
			_ = e.Flush(context.Background())
		case <-tickC:
			if e.closed.Load() {
				return
			}
			if e.mem.Active().LogCount()+e.mem.Active().SpanCount() == 0 && len(e.mem.Frozen()) == 0 {
				continue
			}
			_ = e.Flush(context.Background())
		}
	}
}

func (e *Engine) signalFlush() {
	select {
	case e.flushCh <- struct{}{}:
	default:
	}
}

func (e *Engine) maybeFlushLocked() {
	active := e.mem.Active()
	if active.ShouldFlush() || len(e.mem.Frozen()) > 0 {
		e.signalFlush()
	}
}

// Close stops background flushing, optionally flushes remaining memtable data,
// and releases WAL and block handles. Close is idempotent.
func (e *Engine) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !e.closed.CompareAndSwap(false, true) {
		return nil
	}

	close(e.stopCh)
	e.wg.Wait()

	var flushErr error
	if e.cfg.flushOnClose() {
		flushErr = e.flushLocked(ctx, true)
	}

	blockErr := e.closeBlocks()
	var walErr error
	if e.wal != nil {
		walErr = e.wal.Close()
	}
	if flushErr != nil {
		return flushErr
	}
	if blockErr != nil {
		return blockErr
	}
	if walErr != nil {
		return fmt.Errorf("storage: close wal: %w", walErr)
	}
	return ctx.Err()
}

func (e *Engine) check(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if e.closed.Load() {
		return ErrClosed
	}
	return nil
}

func (e *Engine) checkOpen() error {
	if e.closed.Load() {
		return ErrClosed
	}
	return nil
}

// Stats returns a snapshot of block, memtable, and flush counters.
func (e *Engine) Stats() EngineStats {
	e.viewMu.RLock()
	defer e.viewMu.RUnlock()

	stats := EngineStats{
		BlockCount:     len(e.blocks),
		LastFlushedLSN: e.lastFlushedLSN.Load(),
	}
	for _, blk := range e.blocks {
		stats.DiskBytes += blk.diskBytes
		stats.LogCount += int64(blk.meta.LogCount)
		stats.SpanCount += int64(blk.meta.SpanCount)
	}

	active := e.mem.Active()
	stats.ActiveMemtableBytes = active.Bytes()
	stats.MemtableRecords = active.LogCount() + active.SpanCount()
	stats.LogCount += active.LogCount()
	stats.SpanCount += active.SpanCount()
	for _, snap := range e.mem.Frozen() {
		stats.FrozenMemtableBytes += snap.Bytes
		stats.MemtableRecords += snap.LogCount + snap.SpanCount
		stats.LogCount += snap.LogCount
		stats.SpanCount += snap.SpanCount
	}
	stats.MemtableBytes = stats.ActiveMemtableBytes + stats.FrozenMemtableBytes
	stats.FlushesTotal = e.flushes.Load()
	compact := e.compactStats.Snapshot()
	stats.CompactionsTotal = compact.Runs
	stats.ExpiredBlocksTotal = compact.BlocksExpired
	if e.wal != nil {
		stats.WALBytes = e.wal.SizeBytes()
	}
	return stats
}
