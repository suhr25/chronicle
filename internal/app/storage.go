package app

import (
	"context"
	"fmt"
	"sync"

	"github.com/suhr25/chronicle/internal/config"
	"github.com/suhr25/chronicle/internal/storage"
)

// Storage is a lifecycle-managed storage.Engine.
type Storage struct {
	cfg    config.StorageConfig
	engine *storage.Engine

	mu sync.Mutex
}

// NewStorage constructs a storage component from cfg. The engine is opened
// during Start so process boot can fail before listeners accept traffic.
func NewStorage(cfg config.StorageConfig) *Storage {
	return &Storage{cfg: cfg}
}

// Name implements Component.
func (s *Storage) Name() string { return "storage" }

// Engine returns the opened storage engine, or nil before Start.
func (s *Storage) Engine() *storage.Engine {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.engine
}

// Start implements Component.
func (s *Storage) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	eng, err := storage.Open(storage.Config{
		DataDir:               s.cfg.DataDir,
		FlushThreshold:        int64(s.cfg.MemtableSize),
		WALSyncMode:           s.cfg.WALSyncMode,
		RetentionTTL:          s.cfg.Retention,
		CompactionInterval:    s.cfg.CompactionInterval,
		CompactionMinBlocks:   s.cfg.CompactionMinBlocks,
		CompactionMaxBlocks:   s.cfg.CompactionMaxBlocks,
		CompactionTargetBytes: int64(s.cfg.CompactionTargetBytes),
		CompactionMaxSpan:     s.cfg.CompactionMaxSpan,
	})
	if err != nil {
		return fmt.Errorf("open storage: %w", err)
	}

	s.mu.Lock()
	s.engine = eng
	s.mu.Unlock()
	return nil
}

// Stop implements Component.
func (s *Storage) Stop(ctx context.Context) error {
	s.mu.Lock()
	eng := s.engine
	s.engine = nil
	s.mu.Unlock()
	if eng == nil {
		return nil
	}
	if err := eng.Close(ctx); err != nil {
		return fmt.Errorf("close storage: %w", err)
	}
	return nil
}
