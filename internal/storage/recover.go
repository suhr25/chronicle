package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/suhr25/chronicle/internal/block"
	"github.com/suhr25/chronicle/internal/wal"
)

func (e *Engine) recover() error {
	if err := cleanupTempBlocks(e.cfg.DataDir); err != nil {
		return err
	}

	cat, err := loadCatalog(e.cfg.DataDir)
	if err != nil {
		return err
	}

	var metas []block.Meta
	if cat != nil {
		metas = make([]block.Meta, 0, len(cat.Blocks))
		for _, id := range cat.Blocks {
			meta, metaErr := readBlockMeta(e.cfg.DataDir, id)
			if metaErr != nil {
				return wrapBlockErr(id, metaErr)
			}
			metas = append(metas, meta)
		}
	} else {
		metas, err = block.ListBlocks(e.cfg.DataDir)
		if err != nil {
			return fmt.Errorf("storage: list blocks: %w", err)
		}
	}

	var maxFlushed uint64
	if cat != nil {
		maxFlushed = cat.MaxLSN
	}
	blocks := make([]*liveBlock, 0, len(metas))
	for _, meta := range metas {
		live, openErr := openLiveBlock(e.cfg.DataDir, meta)
		if openErr != nil {
			for _, blk := range blocks {
				_ = blk.release()
			}
			return wrapBlockErr(meta.ID, openErr)
		}
		if live.meta.MaxLSN > maxFlushed {
			maxFlushed = live.meta.MaxLSN
		}
		blocks = append(blocks, live)
	}
	e.blocks = blocks
	e.lastFlushedLSN.Store(maxFlushed)

	if cat != nil {
		if orphanErr := removeOrphanBlocks(e.cfg.DataDir, cat.Blocks); orphanErr != nil {
			return orphanErr
		}
	}
	if persistErr := e.persistCatalogLocked(); persistErr != nil {
		return persistErr
	}

	w, err := wal.Open(e.cfg.walOptions())
	if err != nil {
		return fmt.Errorf("storage: open wal: %w", err)
	}
	e.wal = w

	if _, err := wal.Replay(walDir(e.cfg.DataDir), func(rec wal.Record) error {
		if rec.LSN <= maxFlushed {
			return nil
		}
		switch rec.Type {
		case wal.RecordTypeLog:
			if rec.Log == nil {
				return fmt.Errorf("storage: wal log record %d missing payload", rec.LSN)
			}
			return e.mem.InsertLog(rec.Log, rec.LSN)
		case wal.RecordTypeSpan:
			if rec.Span == nil {
				return fmt.Errorf("storage: wal span record %d missing payload", rec.LSN)
			}
			return e.mem.InsertSpan(rec.Span, rec.LSN)
		default:
			return fmt.Errorf("storage: unknown wal record type %s", rec.Type)
		}
	}); err != nil {
		return fmt.Errorf("storage: replay wal: %w", err)
	}
	return nil
}

func readBlockMeta(dataDir, id string) (block.Meta, error) {
	reader, err := block.OpenBlock(blockPath(dataDir, id))
	if err != nil {
		return block.Meta{}, err
	}
	meta := reader.Meta()
	_ = reader.Close()
	return meta, nil
}

func cleanupTempBlocks(dataDir string) error {
	root := blocksRoot(dataDir)
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("storage: read blocks dir: %w", err)
	}
	removed := false
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, tmpSuffix) {
			continue
		}
		if err := os.RemoveAll(filepath.Join(root, name)); err != nil {
			return fmt.Errorf("storage: remove stale temp %s: %w", name, err)
		}
		removed = true
	}
	if removed {
		if err := syncDir(root); err != nil {
			return fmt.Errorf("storage: sync blocks dir after temp cleanup: %w", err)
		}
	}
	return nil
}

func removeOrphanBlocks(dataDir string, live []string) error {
	keep := make(map[string]struct{}, len(live))
	for _, id := range live {
		keep[id] = struct{}{}
	}
	root := blocksRoot(dataDir)
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("storage: read blocks dir: %w", err)
	}
	removed := false
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, tmpSuffix) {
			continue
		}
		if _, ok := keep[name]; ok {
			continue
		}
		if err := os.RemoveAll(filepath.Join(root, name)); err != nil {
			return fmt.Errorf("storage: remove orphan block %s: %w", name, err)
		}
		removed = true
	}
	if removed {
		if err := syncDir(root); err != nil {
			return fmt.Errorf("storage: sync blocks dir after orphan cleanup: %w", err)
		}
	}
	return nil
}
