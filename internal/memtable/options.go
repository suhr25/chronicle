package memtable

import (
	"fmt"
	"time"
)

const (
	defaultShardCount = 16
	defaultMaxBytes   = 64 << 20 // 64 MiB
	maxShardCount     = 1 << 12  // 4096
)

// Options configures a Table or Manager.
type Options struct {
	// ShardCount is the number of independent shards. Zero selects the
	// default of 16. Non-zero values are rounded up to the next power of two.
	ShardCount int
	// MaxBytes is the soft memory threshold that ShouldFlush reports.
	// Zero selects the default of 64 MiB.
	MaxBytes int64
	// MaxAge is an optional maximum age of a non-empty table before
	// ShouldFlush reports true. Zero disables age-based flushing.
	MaxAge time.Duration
}

func (o Options) withDefaults() (Options, error) {
	if o.ShardCount < 0 {
		return Options{}, fmt.Errorf("%w: shard count must be greater than 0", ErrInvalidOptions)
	}
	if o.ShardCount == 0 {
		o.ShardCount = defaultShardCount
	}
	o.ShardCount = nextPowerOfTwo(o.ShardCount)
	if o.ShardCount > maxShardCount {
		return Options{}, fmt.Errorf("%w: shard count must be at most %d", ErrInvalidOptions, maxShardCount)
	}
	if o.MaxBytes < 0 {
		return Options{}, fmt.Errorf("%w: max bytes must be greater than 0", ErrInvalidOptions)
	}
	if o.MaxBytes == 0 {
		o.MaxBytes = defaultMaxBytes
	}
	if o.MaxAge < 0 {
		return Options{}, fmt.Errorf("%w: max age must be greater than or equal to 0", ErrInvalidOptions)
	}
	return o, nil
}

func nextPowerOfTwo(n int) int {
	if n <= 1 {
		return 1
	}
	n--
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	n++
	return n
}
