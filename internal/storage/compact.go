package storage

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/compaction"
)

const defaultRetentionInterval = time.Minute

func (c Config) compactionConfig() compaction.Config {
	return compaction.Config{
		MinBlocks:        c.CompactionMinBlocks,
		MaxBlocks:        c.CompactionMaxBlocks,
		TargetBlockBytes: c.CompactionTargetBytes,
		MaxBlockSpan:     c.CompactionMaxSpan,
		Interval:         c.CompactionInterval,
		RetentionTTL:     c.RetentionTTL,
	}
}

func (e *Engine) maintenanceLoop() {
	defer e.wg.Done()

	interval := e.cfg.CompactionInterval
	if interval <= 0 && e.cfg.RetentionTTL > 0 {
		interval = defaultRetentionInterval
	}
	if interval <= 0 {
		return
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-e.stopCh:
			return
		case <-ticker.C:
			if e.closed.Load() {
				return
			}
			ctx := context.Background()
			if e.cfg.CompactionInterval > 0 {
				_ = e.CompactOnce(ctx)
			}
			if e.cfg.RetentionTTL > 0 {
				_ = e.EnforceRetention(ctx)
			}
		}
	}
}

// CompactOnce plans and merges eligible block groups once.
func (e *Engine) CompactOnce(ctx context.Context) error {
	if err := e.check(ctx); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	e.compactMu.Lock()
	defer e.compactMu.Unlock()
	if err := e.checkOpen(); err != nil {
		return err
	}

	infos := e.blockInfos()
	groups, err := compaction.Plan(infos, e.cfg.compactionConfig())
	if err != nil {
		e.compactStats.AddError()
		return err
	}
	if len(groups) == 0 {
		return nil
	}

	var first error
	for _, group := range groups {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := e.compactGroup(group); err != nil {
			e.compactStats.AddError()
			if first == nil {
				first = err
			}
		}
	}
	return first
}

func (e *Engine) compactGroup(group compaction.Group) error {
	result, err := compaction.CompactGroup(e.cfg.DataDir, group.Blocks)
	if err != nil {
		return err
	}
	if err := e.ReplaceBlocks(group.IDs(), result.Meta.ID); err != nil {
		_ = block.DeleteBlock(e.cfg.DataDir, result.Meta.ID)
		return err
	}
	reclaimed := result.SourceBytes - result.CompactedBytes
	e.compactStats.AddRun(len(group.Blocks), 1, reclaimed)
	return nil
}

// EnforceRetention deletes committed blocks whose MaxTime is older than
// now-RetentionTTL. The catalog MaxLSN is preserved so WAL recovery cannot
// replay records that belonged to expired blocks.
func (e *Engine) EnforceRetention(ctx context.Context) error {
	if err := e.check(ctx); err != nil {
		return err
	}
	if e.cfg.RetentionTTL <= 0 {
		return nil
	}

	e.compactMu.Lock()
	defer e.compactMu.Unlock()
	if err := e.checkOpen(); err != nil {
		return err
	}

	expired := compaction.PlanExpired(e.blockInfos(), time.Now(), e.cfg.RetentionTTL)
	if len(expired) == 0 {
		return nil
	}
	ids := make([]string, len(expired))
	var bytes int64
	var maxLSN uint64
	for i, blk := range expired {
		ids[i] = blk.ID
		bytes += blk.Bytes
		if blk.MaxLSN > maxLSN {
			maxLSN = blk.MaxLSN
		}
	}
	if err := e.RemoveBlocks(ids); err != nil {
		e.compactStats.AddError()
		return err
	}
	if maxLSN > e.lastFlushedLSN.Load() {
		e.lastFlushedLSN.Store(maxLSN)
		e.viewMu.Lock()
		persistErr := e.persistCatalogLocked()
		e.viewMu.Unlock()
		if persistErr != nil {
			e.compactStats.AddError()
			return persistErr
		}
	}
	e.compactStats.AddExpired(len(ids), bytes)
	return nil
}

// ReplaceBlocks atomically swaps oldIDs for newID in the live catalog and
// retires the source block directories after concurrent readers release them.
func (e *Engine) ReplaceBlocks(oldIDs []string, newID string) error {
	if len(oldIDs) == 0 || newID == "" {
		return fmt.Errorf("%w: replace requires source ids and a new block", ErrInvalidConfig)
	}

	live, err := openLiveBlock(e.cfg.DataDir, block.Meta{ID: newID})
	if err != nil {
		return fmt.Errorf("storage: open compacted block: %w", err)
	}

	e.viewMu.Lock()
	index := make(map[string]int, len(e.blocks))
	for i, blk := range e.blocks {
		index[blk.meta.ID] = i
	}
	retired := make([]*liveBlock, 0, len(oldIDs))
	remove := make(map[string]struct{}, len(oldIDs))
	for _, id := range oldIDs {
		if _, ok := index[id]; !ok {
			e.viewMu.Unlock()
			_ = live.release()
			return fmt.Errorf("storage: replace missing block %s", id)
		}
		remove[id] = struct{}{}
	}

	next := make([]*liveBlock, 0, len(e.blocks)-len(oldIDs)+1)
	for _, blk := range e.blocks {
		if _, ok := remove[blk.meta.ID]; ok {
			retired = append(retired, blk)
			continue
		}
		next = append(next, blk)
	}
	next = append(next, live)
	sortLiveBlocks(next)
	e.blocks = next
	if live.meta.MaxLSN > e.lastFlushedLSN.Load() {
		e.lastFlushedLSN.Store(live.meta.MaxLSN)
	}
	persistErr := e.persistCatalogLocked()
	e.viewMu.Unlock()
	if persistErr != nil {
		return persistErr
	}

	for _, blk := range retired {
		blk.dropFiles.Store(true)
		_ = blk.release()
	}
	return nil
}

// RemoveBlocks drops ids from the live catalog and deletes their directories
// after concurrent readers release them. The highest persisted MaxLSN is kept.
func (e *Engine) RemoveBlocks(ids []string) error {
	if len(ids) == 0 {
		return nil
	}

	e.viewMu.Lock()
	index := make(map[string]struct{}, len(e.blocks))
	for _, blk := range e.blocks {
		index[blk.meta.ID] = struct{}{}
	}
	remove := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, ok := index[id]; !ok {
			e.viewMu.Unlock()
			return fmt.Errorf("storage: remove missing block %s", id)
		}
		remove[id] = struct{}{}
	}

	retired := make([]*liveBlock, 0, len(ids))
	next := make([]*liveBlock, 0, len(e.blocks)-len(ids))
	for _, blk := range e.blocks {
		if _, ok := remove[blk.meta.ID]; ok {
			if blk.meta.MaxLSN > e.lastFlushedLSN.Load() {
				e.lastFlushedLSN.Store(blk.meta.MaxLSN)
			}
			retired = append(retired, blk)
			continue
		}
		next = append(next, blk)
	}
	e.blocks = next
	persistErr := e.persistCatalogLocked()
	e.viewMu.Unlock()
	if persistErr != nil {
		return persistErr
	}

	for _, blk := range retired {
		blk.dropFiles.Store(true)
		_ = blk.release()
	}
	return nil
}

// CompactionStats returns a snapshot of compaction and retention counters.
func (e *Engine) CompactionStats() compaction.Counters {
	return e.compactStats.Snapshot()
}

func (e *Engine) blockInfos() []compaction.Info {
	blocks := e.snapshotBlocks()
	defer releaseBlocks(blocks)
	out := make([]compaction.Info, 0, len(blocks))
	for _, blk := range blocks {
		out = append(out, compaction.Info{
			ID:              blk.meta.ID,
			MinTime:         blk.meta.MinTime,
			MaxTime:         blk.meta.MaxTime,
			MinLSN:          blk.meta.MinLSN,
			MaxLSN:          blk.meta.MaxLSN,
			Bytes:           blk.diskBytes,
			LogCount:        blk.meta.LogCount,
			SpanCount:       blk.meta.SpanCount,
			CompactionLevel: blk.meta.CompactionLevel,
		})
	}
	return out
}

func sortLiveBlocks(blocks []*liveBlock) {
	sort.Slice(blocks, func(i, j int) bool {
		if blocks[i].meta.MinTime != blocks[j].meta.MinTime {
			return blocks[i].meta.MinTime < blocks[j].meta.MinTime
		}
		return blocks[i].meta.ID < blocks[j].meta.ID
	})
}
