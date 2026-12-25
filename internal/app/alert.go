package app

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/suhr25/chronicle/internal/alert"
	"github.com/suhr25/chronicle/internal/config"
	"github.com/suhr25/chronicle/internal/query"
)

// Alert is a lifecycle-managed alerting engine bound to storage and HTTP.
type Alert struct {
	cfg   config.StorageConfig
	store *Storage
	http  *HTTPServer
	log   *slog.Logger

	mu     sync.Mutex
	rules  *alert.Store
	engine *alert.Engine
}

// NewAlert constructs an alerting component. Storage must start first so the
// query engine can read persisted records, and HTTP should start after routes
// are mounted.
func NewAlert(cfg config.StorageConfig, store *Storage, httpServer *HTTPServer, logger *slog.Logger) *Alert {
	if logger == nil {
		logger = slog.Default()
	}
	return &Alert{
		cfg:   cfg,
		store: store,
		http:  httpServer,
		log:   logger,
	}
}

// Name implements Component.
func (a *Alert) Name() string { return "alert" }

// Engine returns the running alerting engine, or nil before Start.
func (a *Alert) Engine() *alert.Engine {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.engine
}

// Start implements Component.
func (a *Alert) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.store == nil {
		return fmt.Errorf("alert requires storage")
	}
	eng := a.store.Engine()
	if eng == nil {
		return fmt.Errorf("storage engine is not open")
	}

	rules, err := alert.OpenStore(a.cfg.DataDir)
	if err != nil {
		return fmt.Errorf("open alert store: %w", err)
	}
	engine := alert.NewEngine(alert.EngineOptions{
		Store:  rules,
		Query:  query.New(eng, query.Options{DefaultLimit: query.MaxResultLimit}),
		Logger: a.log,
	})
	if err := engine.Start(ctx); err != nil {
		return fmt.Errorf("start alert engine: %w", err)
	}
	handler := alert.NewHandler(rules, engine)
	if a.http != nil {
		handler.Register(a.http.Mux())
	}

	a.mu.Lock()
	a.rules = rules
	a.engine = engine
	a.mu.Unlock()

	a.log.Info("alerting engine started", "data_dir", a.cfg.DataDir)
	return nil
}

// Stop implements Component.
func (a *Alert) Stop(ctx context.Context) error {
	a.mu.Lock()
	engine := a.engine
	a.engine = nil
	a.rules = nil
	a.mu.Unlock()
	if engine == nil {
		return nil
	}
	if err := engine.Stop(ctx); err != nil {
		return fmt.Errorf("stop alert engine: %w", err)
	}
	return nil
}
