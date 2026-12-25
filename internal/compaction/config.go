package compaction

import (
	"fmt"
	"time"
)

const (
	defaultMinBlocks        = 2
	defaultMaxBlocks        = 8
	defaultTargetBlockBytes = 64 << 20 // 64 MiB
)

// Config controls candidate selection, merge sizing, and retention.
type Config struct {
	// MinBlocks is the smallest group Plan will emit. Zero selects 2.
	MinBlocks int
	// MaxBlocks is the largest group Plan will emit. Zero selects 8.
	MaxBlocks int
	// TargetBlockBytes is the preferred compacted block size. Blocks at or
	// above this size that do not overlap others are treated as optimal.
	// Zero selects 64 MiB.
	TargetBlockBytes int64
	// MaxBlockSpan is the maximum MinTime-to-MaxTime span of a merge group.
	// Zero leaves the span unbounded.
	MaxBlockSpan time.Duration
	// Interval is the background compaction period. Zero disables the ticker.
	Interval time.Duration
	// RetentionTTL is how long committed blocks are kept. Zero disables TTL
	// expiration. A block expires when its MaxTime is older than now-TTL.
	RetentionTTL time.Duration
}

// Info is the planner view of a committed block.
type Info struct {
	ID              string
	MinTime         int64
	MaxTime         int64
	MinLSN          uint64
	MaxLSN          uint64
	Bytes           int64
	LogCount        int
	SpanCount       int
	CompactionLevel int
}

// Group is a set of source blocks selected for a single merge.
type Group struct {
	Blocks []Info
}

// IDs returns the source block identifiers in group order.
func (g Group) IDs() []string {
	ids := make([]string, len(g.Blocks))
	for i, blk := range g.Blocks {
		ids[i] = blk.ID
	}
	return ids
}

func (c Config) withDefaults() (Config, error) {
	if c.MinBlocks < 0 {
		return Config{}, fmt.Errorf("%w: min blocks must be greater than 0", ErrInvalidConfig)
	}
	if c.MinBlocks == 0 {
		c.MinBlocks = defaultMinBlocks
	}
	if c.MaxBlocks < 0 {
		return Config{}, fmt.Errorf("%w: max blocks must be greater than 0", ErrInvalidConfig)
	}
	if c.MaxBlocks == 0 {
		c.MaxBlocks = defaultMaxBlocks
	}
	if c.MaxBlocks < c.MinBlocks {
		return Config{}, fmt.Errorf("%w: max blocks must be >= min blocks", ErrInvalidConfig)
	}
	if c.TargetBlockBytes < 0 {
		return Config{}, fmt.Errorf("%w: target block bytes must be greater than 0", ErrInvalidConfig)
	}
	if c.TargetBlockBytes == 0 {
		c.TargetBlockBytes = defaultTargetBlockBytes
	}
	if c.MaxBlockSpan < 0 {
		return Config{}, fmt.Errorf("%w: max block span must be greater than 0", ErrInvalidConfig)
	}
	if c.Interval < 0 {
		return Config{}, fmt.Errorf("%w: interval must be greater than 0", ErrInvalidConfig)
	}
	if c.RetentionTTL < 0 {
		return Config{}, fmt.Errorf("%w: retention ttl must be greater than 0", ErrInvalidConfig)
	}
	return c, nil
}

// Normalize validates cfg and fills zero values with defaults.
func (c Config) Normalize() (Config, error) {
	return c.withDefaults()
}
