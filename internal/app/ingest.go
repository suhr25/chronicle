package app

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/suhr25/chronicle/internal/config"
	"github.com/suhr25/chronicle/internal/ingest"
)

// Ingest is a lifecycle-managed ingest.Ingester bound to storage and HTTP.
type Ingest struct {
	cfg    config.IngestConfig
	store  *Storage
	http   *HTTPServer
	log    *slog.Logger
	ingest *ingest.Ingester

	mu sync.Mutex
}

// NewIngest constructs an ingest component. Storage must start first so the
// engine is available, and HTTP should start after routes are mounted.
func NewIngest(cfg config.IngestConfig, store *Storage, httpServer *HTTPServer, logger *slog.Logger) *Ingest {
	if logger == nil {
		logger = slog.Default()
	}
	return &Ingest{
		cfg:   cfg,
		store: store,
		http:  httpServer,
		log:   logger,
	}
}

// Name implements Component.
func (i *Ingest) Name() string { return "ingest" }

// Ingester returns the running pipeline, or nil before Start.
func (i *Ingest) Ingester() *ingest.Ingester {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.ingest
}

// Start implements Component.
func (i *Ingest) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if i.store == nil {
		return fmt.Errorf("ingest requires storage")
	}
	eng := i.store.Engine()
	if eng == nil {
		return fmt.Errorf("storage engine is not open")
	}

	queueCapacity := i.cfg.QueueCapacity
	if queueCapacity <= 0 {
		queueCapacity = i.cfg.QueueDepth
	}
	rate := i.cfg.RateLimitPerSec
	if rate <= 0 {
		rate = i.cfg.RateLimit
	}

	pipeline, err := ingest.New(ingest.Config{
		MaxBodyBytes:    int64(i.cfg.MaxBodyBytes),
		MaxBatchSize:    i.cfg.MaxBatchSize,
		QueueCapacity:   queueCapacity,
		RateLimitPerSec: rate,
		RateLimitBurst:  i.cfg.RateLimitBurst,
		FlushInterval:   i.cfg.FlushInterval,
	}, eng)
	if err != nil {
		return fmt.Errorf("open ingest: %w", err)
	}
	pipeline.Start()

	if i.http != nil {
		pipeline.Register(i.http.Mux())
	}

	i.mu.Lock()
	i.ingest = pipeline
	i.mu.Unlock()

	i.log.Info("ingest pipeline started",
		"max_body_bytes", i.cfg.MaxBodyBytes,
		"max_batch_size", i.cfg.MaxBatchSize,
		"queue_capacity", queueCapacity,
		"rate_limit_per_sec", rate,
	)
	return nil
}

// Stop implements Component. It drains queued batches before storage closes.
func (i *Ingest) Stop(ctx context.Context) error {
	i.mu.Lock()
	pipeline := i.ingest
	i.ingest = nil
	i.mu.Unlock()
	if pipeline == nil {
		return nil
	}
	if err := pipeline.Close(ctx); err != nil {
		return fmt.Errorf("close ingest: %w", err)
	}
	return nil
}
