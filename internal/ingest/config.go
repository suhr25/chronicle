package ingest

import (
	"context"
	"fmt"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

const (
	defaultMaxBodyBytes  = 4 << 20
	defaultMaxBatchSize  = 1000
	defaultQueueCapacity = 10000
	defaultFlushInterval = 50 * time.Millisecond
	defaultWorkers       = 2
)

// Writer is the storage sink used by the ingest pipeline.
type Writer interface {
	AppendLogs(ctx context.Context, entries []model.LogEntry) error
	AppendSpans(ctx context.Context, spans []model.Span) error
}

// Config controls payload limits, admission, and flush behavior.
type Config struct {
	// MaxBodyBytes is the maximum decompressed request size. Zero selects 4MiB.
	MaxBodyBytes int64
	// MaxBatchSize is the maximum records accepted in one request and the
	// micro-batch flush threshold. Zero selects 1000.
	MaxBatchSize int
	// QueueCapacity is the maximum number of records waiting to be flushed.
	// Zero selects 10000.
	QueueCapacity int
	// RateLimitPerSec is the sustained record admission rate. Zero disables
	// rate limiting.
	RateLimitPerSec int
	// RateLimitBurst is the token-bucket burst size. Zero selects
	// RateLimitPerSec when limiting is enabled.
	RateLimitBurst int
	// FlushInterval is how long a worker waits before flushing a partial
	// micro-batch. Zero selects 50ms.
	FlushInterval time.Duration
	// Workers is the flush worker count. Zero selects 2.
	Workers int
}

func (c Config) withDefaults() (Config, error) {
	if c.MaxBodyBytes < 0 {
		return Config{}, fmt.Errorf("%w: max body bytes must be greater than 0", ErrInvalidConfig)
	}
	if c.MaxBodyBytes == 0 {
		c.MaxBodyBytes = defaultMaxBodyBytes
	}
	if c.MaxBatchSize < 0 {
		return Config{}, fmt.Errorf("%w: max batch size must be greater than 0", ErrInvalidConfig)
	}
	if c.MaxBatchSize == 0 {
		c.MaxBatchSize = defaultMaxBatchSize
	}
	if c.QueueCapacity < 0 {
		return Config{}, fmt.Errorf("%w: queue capacity must be greater than 0", ErrInvalidConfig)
	}
	if c.QueueCapacity == 0 {
		c.QueueCapacity = defaultQueueCapacity
	}
	if c.RateLimitPerSec < 0 {
		return Config{}, fmt.Errorf("%w: rate limit must be greater than or equal to 0", ErrInvalidConfig)
	}
	if c.RateLimitBurst < 0 {
		return Config{}, fmt.Errorf("%w: rate limit burst must be greater than or equal to 0", ErrInvalidConfig)
	}
	if c.RateLimitPerSec > 0 && c.RateLimitBurst == 0 {
		c.RateLimitBurst = c.RateLimitPerSec
	}
	if c.FlushInterval < 0 {
		return Config{}, fmt.Errorf("%w: flush interval must be greater than 0", ErrInvalidConfig)
	}
	if c.FlushInterval == 0 {
		c.FlushInterval = defaultFlushInterval
	}
	if c.Workers < 0 {
		return Config{}, fmt.Errorf("%w: workers must be greater than 0", ErrInvalidConfig)
	}
	if c.Workers == 0 {
		c.Workers = defaultWorkers
	}
	return c, nil
}

func (c Config) maxInFlightBytes() int64 {
	limit := c.MaxBodyBytes * 8
	const floor = 16 << 20
	if limit < floor {
		return floor
	}
	return limit
}
