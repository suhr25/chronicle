package block

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// ListBlocks scans dir/blocks and returns metadata for every complete block,
// sorted by MinTime and then ID. Stale temporary directories ending in .tmp
// are ignored.
func ListBlocks(dir string) ([]Meta, error) {
	root := blocksRoot(dir)
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	out := make([]Meta, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, tmpSuffix) {
			continue
		}
		meta, err := readMeta(filepath.Join(root, name, metaFileName))
		if err != nil {
			return nil, err
		}
		if meta.ID != name {
			return nil, fmt.Errorf("%w: directory %q does not match id %q", ErrInvalidBlock, name, meta.ID)
		}
		out = append(out, meta)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].MinTime == out[j].MinTime {
			return out[i].ID < out[j].ID
		}
		return out[i].MinTime < out[j].MinTime
	})
	return out, nil
}

// DeleteBlock removes the block identified by id under dir/blocks.
func DeleteBlock(dir, id string) error {
	if err := validateBlockID(id); err != nil {
		return err
	}
	path := blockDir(dir, id)
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("%w: %s", ErrBlockNotFound, id)
		}
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %s is not a directory", ErrInvalidBlock, id)
	}
	if err := os.RemoveAll(path); err != nil {
		return fmt.Errorf("block: delete %s: %w", id, err)
	}
	if err := syncDir(blocksRoot(dir)); err != nil {
		return fmt.Errorf("block: sync after delete: %w", err)
	}
	return nil
}
