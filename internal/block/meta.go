package block

import (
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

const (
	// FormatVersion is the current on-disk block format version.
	FormatVersion = 1
	// DefaultChunkSize is the number of records stored in each compressed chunk
	// when WriteInput.ChunkSize is zero.
	DefaultChunkSize = 4096

	blocksDirName  = "blocks"
	tmpSuffix      = ".tmp"
	metaFileName   = "meta.json"
	logsFileName   = "logs.blk"
	spansFileName  = "spans.blk"
	tracesFileName = "traces.idx"
)

// Meta describes an immutable on-disk block.
type Meta struct {
	ID                string           `json:"ID"`
	Version           int              `json:"Version"`
	MinTime           int64            `json:"MinTime"`
	MaxTime           int64            `json:"MaxTime"`
	MinLSN            uint64           `json:"MinLSN"`
	MaxLSN            uint64           `json:"MaxLSN"`
	LogCount          int              `json:"LogCount"`
	SpanCount         int              `json:"SpanCount"`
	UncompressedBytes int64            `json:"UncompressedBytes"`
	CompressedBytes   int64            `json:"CompressedBytes"`
	Services          []string         `json:"Services"`
	Severities        []model.Severity `json:"Severities"`
	CreatedAt         time.Time        `json:"CreatedAt"`
	CompactionLevel   int              `json:"CompactionLevel"`
	Sources           []string         `json:"Sources"`
	LogsCRC32         uint32           `json:"LogsCRC32"`
	SpansCRC32        uint32           `json:"SpansCRC32"`
}

// WriteInput is the payload and metadata used to materialize a new block.
type WriteInput struct {
	ID              string
	Logs            []*model.LogEntry
	Spans           []*model.Span
	MinLSN          uint64
	MaxLSN          uint64
	CompactionLevel int
	Sources         []string
	ChunkSize       int
}
