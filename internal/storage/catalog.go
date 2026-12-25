package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/index"
)

const catalogFileName = "catalog.json"

type liveBlock struct {
	meta      block.Meta
	reader    *block.Reader
	logsIdx   *index.Index
	spansIdx  *index.Index
	diskBytes int64
	dir       string

	refs      atomic.Int32
	dropFiles atomic.Bool
}

type blockCatalog struct {
	Version int      `json:"version"`
	MaxLSN  uint64   `json:"max_lsn"`
	Blocks  []string `json:"blocks"`
}

func (b *liveBlock) acquire() bool {
	if b == nil {
		return false
	}
	for {
		n := b.refs.Load()
		if n <= 0 {
			return false
		}
		if b.refs.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func (b *liveBlock) release() error {
	if b == nil {
		return nil
	}
	if b.refs.Add(-1) != 0 {
		return nil
	}
	err := b.close()
	if b.dropFiles.Load() && b.dir != "" {
		if rmErr := os.RemoveAll(b.dir); rmErr != nil && err == nil {
			err = rmErr
		}
	}
	return err
}

func (b *liveBlock) close() error {
	if b == nil || b.reader == nil {
		return nil
	}
	err := b.reader.Close()
	b.reader = nil
	return err
}

func (e *Engine) closeBlocks() error {
	e.viewMu.Lock()
	blocks := e.blocks
	e.blocks = nil
	e.viewMu.Unlock()

	var first error
	for _, blk := range blocks {
		if err := blk.release(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (e *Engine) snapshotBlocks() []*liveBlock {
	e.viewMu.RLock()
	defer e.viewMu.RUnlock()
	return e.snapshotBlocksLocked()
}

func (e *Engine) snapshotBlocksLocked() []*liveBlock {
	if len(e.blocks) == 0 {
		return nil
	}
	out := make([]*liveBlock, 0, len(e.blocks))
	for _, blk := range e.blocks {
		if blk.acquire() {
			out = append(out, blk)
		}
	}
	return out
}

func releaseBlocks(blocks []*liveBlock) {
	for _, blk := range blocks {
		_ = blk.release()
	}
}

func openLiveBlock(dataDir string, meta block.Meta) (*liveBlock, error) {
	dir := blockPath(dataDir, meta.ID)
	reader, err := block.OpenBlock(dir)
	if err != nil {
		return nil, err
	}
	logsIdx, spansIdx, err := loadOrRebuildIndexes(dir, reader)
	if err != nil {
		_ = reader.Close()
		return nil, err
	}
	live := &liveBlock{
		meta:      reader.Meta(),
		reader:    reader,
		logsIdx:   logsIdx,
		spansIdx:  spansIdx,
		diskBytes: blockDiskBytes(dir, reader.Meta()),
		dir:       dir,
	}
	live.refs.Store(1)
	return live, nil
}

func blockDiskBytes(dir string, meta block.Meta) int64 {
	total := meta.CompressedBytes
	for _, name := range []string{logsIndexName, spansIndexName} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		total += info.Size()
	}
	return total
}

func timeOverlaps(minTime, maxTime, start, end int64) bool {
	if start > 0 && maxTime < start {
		return false
	}
	if end > 0 && minTime > end {
		return false
	}
	return true
}

func wrapBlockErr(id string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("storage: block %s: %w", id, err)
}

func catalogPath(dataDir string) string {
	return filepath.Join(dataDir, catalogFileName)
}

func loadCatalog(dataDir string) (*blockCatalog, error) {
	data, err := os.ReadFile(catalogPath(dataDir))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("storage: read catalog: %w", err)
	}
	var cat blockCatalog
	if err := json.Unmarshal(data, &cat); err != nil {
		return nil, fmt.Errorf("storage: parse catalog: %w", err)
	}
	return &cat, nil
}

func (e *Engine) persistCatalogLocked() error {
	ids := make([]string, 0, len(e.blocks))
	maxLSN := e.lastFlushedLSN.Load()
	for _, blk := range e.blocks {
		ids = append(ids, blk.meta.ID)
		if blk.meta.MaxLSN > maxLSN {
			maxLSN = blk.meta.MaxLSN
		}
	}
	if maxLSN > e.lastFlushedLSN.Load() {
		e.lastFlushedLSN.Store(maxLSN)
	}
	cat := blockCatalog{
		Version: 1,
		MaxLSN:  e.lastFlushedLSN.Load(),
		Blocks:  ids,
	}
	return writeCatalog(e.cfg.DataDir, cat)
}

func writeCatalog(dataDir string, cat blockCatalog) error {
	data, err := json.MarshalIndent(cat, "", "  ")
	if err != nil {
		return fmt.Errorf("storage: encode catalog: %w", err)
	}
	data = append(data, '\n')
	path := catalogPath(dataDir)
	tmp := path + tmpSuffix
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("storage: create catalog temp: %w", err)
	}
	_, writeErr := f.Write(data)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("storage: write catalog: %w", writeErr)
	}
	if syncErr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("storage: sync catalog: %w", syncErr)
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("storage: close catalog: %w", closeErr)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("storage: publish catalog: %w", err)
	}
	if err := syncDir(dataDir); err != nil {
		return fmt.Errorf("storage: sync data dir after catalog: %w", err)
	}
	return nil
}
