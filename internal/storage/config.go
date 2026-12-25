package storage

import (
	"fmt"
	"strings"
	"time"

	"github.com/suhr25/chronicle/internal/wal"
)

const (
	defaultDataDir        = "./data"
	defaultFlushThreshold = 64 << 20 // 64 MiB
	defaultFlushInterval  = 5 * time.Second
	defaultWALSyncMode    = WALSyncBatch
	defaultShardCount     = 16
	defaultWALSegmentSize = 64 << 20
	minFlushThreshold     = 1
)

// WAL sync mode names accepted by Config.WALSyncMode.
const (
	// WALSyncAlways fsyncs the WAL after every write.
	WALSyncAlways = "always"
	// WALSyncBatch fsyncs the WAL on a background interval.
	WALSyncBatch = "batch"
	// WALSyncNone leaves WAL fsync to explicit syncs and Close.
	WALSyncNone = "none"
)

// Config controls Engine directories, flush policy, and WAL durability.
type Config struct {
	// DataDir is the root directory for WAL segments and immutable blocks.
	// Empty selects "./data".
	DataDir string
	// FlushThreshold is the active memtable size in bytes that triggers a
	// flush. Zero selects the default of 64 MiB.
	FlushThreshold int64
	// FlushInterval is the period of the background flush ticker. Zero
	// selects the default of 5s. A negative value disables periodic flush.
	FlushInterval time.Duration
	// WALSyncMode is always, batch, or none. Empty selects batch.
	WALSyncMode string
	// WALSyncInterval is the fsync period used by batch mode. Zero selects
	// the WAL default of 100ms.
	WALSyncInterval time.Duration
	// WALSegmentSize is the target WAL segment size before rotation. Zero
	// selects the default of 64 MiB.
	WALSegmentSize int64
	// ShardCount is the memtable shard count. Zero selects the default of 16.
	ShardCount int
	// FlushOnClose controls whether Close flushes remaining memtable data.
	// Nil selects the default of true.
	FlushOnClose *bool
	// CompactionInterval is the background compaction and retention period.
	// Zero disables the compaction ticker. Retention still runs on its own
	// default period when RetentionTTL is set.
	CompactionInterval time.Duration
	// CompactionMinBlocks is the smallest group compacted together. Zero
	// selects the compaction default of 2.
	CompactionMinBlocks int
	// CompactionMaxBlocks is the largest group compacted together. Zero
	// selects the compaction default of 8.
	CompactionMaxBlocks int
	// CompactionTargetBytes is the preferred compacted block size. Zero
	// selects the compaction default of 64 MiB.
	CompactionTargetBytes int64
	// CompactionMaxSpan is the maximum time span of a compacted block.
	// Zero leaves the span unbounded.
	CompactionMaxSpan time.Duration
	// RetentionTTL is how long committed blocks are kept. Zero disables
	// TTL expiration.
	RetentionTTL time.Duration
}

// Bool returns a pointer to v, for optional Config flags.
func Bool(v bool) *bool {
	return &v
}

func (c Config) withDefaults() (Config, error) {
	c.DataDir = strings.TrimSpace(c.DataDir)
	if c.DataDir == "" {
		c.DataDir = defaultDataDir
	}
	if c.FlushThreshold < 0 {
		return Config{}, fmt.Errorf("%w: flush threshold must be greater than 0", ErrInvalidConfig)
	}
	if c.FlushThreshold == 0 {
		c.FlushThreshold = defaultFlushThreshold
	}
	if c.FlushThreshold < minFlushThreshold {
		return Config{}, fmt.Errorf("%w: flush threshold must be greater than 0", ErrInvalidConfig)
	}
	if c.FlushInterval == 0 {
		c.FlushInterval = defaultFlushInterval
	}
	c.WALSyncMode = strings.ToLower(strings.TrimSpace(c.WALSyncMode))
	if c.WALSyncMode == "" {
		c.WALSyncMode = defaultWALSyncMode
	}
	switch c.WALSyncMode {
	case WALSyncAlways, WALSyncBatch, WALSyncNone:
	default:
		return Config{}, fmt.Errorf("%w: wal sync mode %q", ErrInvalidConfig, c.WALSyncMode)
	}
	if c.WALSyncInterval < 0 {
		return Config{}, fmt.Errorf("%w: wal sync interval must be greater than 0", ErrInvalidConfig)
	}
	if c.WALSegmentSize < 0 {
		return Config{}, fmt.Errorf("%w: wal segment size must be greater than 0", ErrInvalidConfig)
	}
	if c.WALSegmentSize == 0 {
		c.WALSegmentSize = defaultWALSegmentSize
	}
	if c.ShardCount < 0 {
		return Config{}, fmt.Errorf("%w: shard count must be greater than 0", ErrInvalidConfig)
	}
	if c.ShardCount == 0 {
		c.ShardCount = defaultShardCount
	}
	if c.FlushOnClose == nil {
		c.FlushOnClose = Bool(true)
	}
	if c.CompactionInterval < 0 {
		return Config{}, fmt.Errorf("%w: compaction interval must be greater than 0", ErrInvalidConfig)
	}
	if c.CompactionMinBlocks < 0 {
		return Config{}, fmt.Errorf("%w: compaction min blocks must be greater than 0", ErrInvalidConfig)
	}
	if c.CompactionMaxBlocks < 0 {
		return Config{}, fmt.Errorf("%w: compaction max blocks must be greater than 0", ErrInvalidConfig)
	}
	if c.CompactionTargetBytes < 0 {
		return Config{}, fmt.Errorf("%w: compaction target bytes must be greater than 0", ErrInvalidConfig)
	}
	if c.CompactionMaxSpan < 0 {
		return Config{}, fmt.Errorf("%w: compaction max span must be greater than 0", ErrInvalidConfig)
	}
	if c.RetentionTTL < 0 {
		return Config{}, fmt.Errorf("%w: retention ttl must be greater than 0", ErrInvalidConfig)
	}
	return c, nil
}

func (c Config) walOptions() wal.Options {
	opts := wal.Options{
		Dir:          walDir(c.DataDir),
		SegmentSize:  c.WALSegmentSize,
		SyncInterval: c.WALSyncInterval,
	}
	switch c.WALSyncMode {
	case WALSyncAlways:
		opts.SyncPolicy = wal.SyncAlways
	case WALSyncNone:
		opts.SyncPolicy = wal.SyncNever
	default:
		opts.SyncPolicy = wal.SyncInterval
	}
	return opts
}

func (c Config) flushOnClose() bool {
	return c.FlushOnClose != nil && *c.FlushOnClose
}
