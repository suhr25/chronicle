package storage

import "path/filepath"

const (
	walDirName     = "wal"
	blocksDirName  = "blocks"
	tmpSuffix      = ".tmp"
	logsIndexName  = "logs.idx"
	spansIndexName = "spans.idx"
	metaFileName   = "meta.json"
)

func walDir(dataDir string) string {
	return filepath.Join(dataDir, walDirName)
}

func blocksRoot(dataDir string) string {
	return filepath.Join(dataDir, blocksDirName)
}

func blockPath(dataDir, id string) string {
	return filepath.Join(blocksRoot(dataDir), id)
}
