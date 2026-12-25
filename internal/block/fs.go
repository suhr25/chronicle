package block

import (
	"fmt"
	"os"
	"path/filepath"
)

func blocksRoot(dataDir string) string {
	return filepath.Join(dataDir, blocksDirName)
}

func blockDir(dataDir, id string) string {
	return filepath.Join(blocksRoot(dataDir), id)
}

func writeFileSync(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(data)
	syncErr := f.Sync()
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func atomicPublish(tmpDir, finalDir, parent string) error {
	if err := os.Rename(tmpDir, finalDir); err != nil {
		return fmt.Errorf("block: rename: %w", err)
	}
	if err := syncDir(parent); err != nil {
		return fmt.Errorf("block: sync parent: %w", err)
	}
	return nil
}
