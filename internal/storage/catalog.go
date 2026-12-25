package storage

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/index"
)

type liveBlock struct {
	meta      block.Meta
	reader    *block.Reader
	logsIdx   *index.Index
	spansIdx  *index.Index
	diskBytes int64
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
	defer e.viewMu.Unlock()
	var first error
	for _, blk := range e.blocks {
		if err := blk.close(); err != nil && first == nil {
			first = err
		}
	}
	e.blocks = nil
	return first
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
	return &liveBlock{
		meta:      reader.Meta(),
		reader:    reader,
		logsIdx:   logsIdx,
		spansIdx:  spansIdx,
		diskBytes: blockDiskBytes(dir, reader.Meta()),
	}, nil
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
