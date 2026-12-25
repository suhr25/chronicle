package wal

import (
	"fmt"
	"strings"
	"time"
)

const (
	defaultSegmentSize  = 64 << 20 // 64 MiB
	defaultSyncInterval = 100 * time.Millisecond
	defaultBufferSize   = 64 << 10 // 64 KiB
	minSegmentSize      = 512
	minBufferSize       = 512
)

// SyncPolicy controls when appended WAL data is flushed to stable storage.
type SyncPolicy uint8

// Supported WAL sync policies.
const (
	// SyncAlways fsyncs the active segment after every append.
	SyncAlways SyncPolicy = iota + 1
	// SyncInterval fsyncs the active segment on a background interval.
	SyncInterval
	// SyncNever leaves durability to explicit Sync calls and Close.
	SyncNever
)

// String returns the canonical name of p.
func (p SyncPolicy) String() string {
	switch p {
	case SyncAlways:
		return "always"
	case SyncInterval:
		return "interval"
	case SyncNever:
		return "never"
	default:
		return fmt.Sprintf("syncpolicy(%d)", uint8(p))
	}
}

func (p SyncPolicy) valid() bool {
	return p == SyncAlways || p == SyncInterval || p == SyncNever
}

// Options configures a WAL instance.
type Options struct {
	// Dir is the directory that holds segment files. It is created if needed.
	Dir string
	// SegmentSize is the target size of an active segment before rotation.
	// Zero selects the default of 64 MiB.
	SegmentSize int64
	// SyncPolicy selects the durability mode. The zero value selects SyncInterval.
	SyncPolicy SyncPolicy
	// SyncInterval is the background fsync period used by SyncInterval.
	// Zero selects the default of 100ms.
	SyncInterval time.Duration
	// BufferSize is the write buffer used for the active segment.
	// Zero selects the default of 64 KiB.
	BufferSize int
}

func (o Options) withDefaults() (Options, error) {
	if strings.TrimSpace(o.Dir) == "" {
		return Options{}, fmt.Errorf("%w: dir must not be empty", ErrInvalidOptions)
	}
	if o.SegmentSize < 0 {
		return Options{}, fmt.Errorf("%w: segment size must be greater than 0", ErrInvalidOptions)
	}
	if o.SegmentSize == 0 {
		o.SegmentSize = defaultSegmentSize
	}
	if o.SegmentSize < minSegmentSize {
		return Options{}, fmt.Errorf("%w: segment size must be at least %d bytes", ErrInvalidOptions, minSegmentSize)
	}
	if o.BufferSize < 0 {
		return Options{}, fmt.Errorf("%w: buffer size must be greater than 0", ErrInvalidOptions)
	}
	if o.BufferSize == 0 {
		o.BufferSize = defaultBufferSize
	}
	if o.BufferSize < minBufferSize {
		return Options{}, fmt.Errorf("%w: buffer size must be at least %d bytes", ErrInvalidOptions, minBufferSize)
	}
	if o.SyncPolicy == 0 {
		o.SyncPolicy = SyncInterval
	}
	if !o.SyncPolicy.valid() {
		return Options{}, fmt.Errorf("%w: sync policy %s", ErrInvalidOptions, o.SyncPolicy)
	}
	if o.SyncInterval < 0 {
		return Options{}, fmt.Errorf("%w: sync interval must be greater than 0", ErrInvalidOptions)
	}
	if o.SyncPolicy == SyncInterval && o.SyncInterval == 0 {
		o.SyncInterval = defaultSyncInterval
	}
	if o.SyncPolicy == SyncInterval && o.SyncInterval <= 0 {
		return Options{}, fmt.Errorf("%w: sync interval must be greater than 0", ErrInvalidOptions)
	}
	return o, nil
}
