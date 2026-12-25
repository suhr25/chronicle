// Package app runs Chronicle components with coordinated startup and shutdown.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/suhr25/chronicle/internal/config"
)

// Component is a runtime unit with an explicit lifecycle.
type Component interface {
	Name() string
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

// Runner starts components, waits for cancellation or a termination signal,
// then stops components in reverse order.
type Runner struct {
	cfg        config.Config
	log        *slog.Logger
	components []Component

	signalCh   chan os.Signal
	notify     func(chan<- os.Signal, ...os.Signal)
	stopNotify func(chan<- os.Signal)
}

// Option customizes a Runner.
type Option func(*Runner)

// WithSignalChannel injects a signal channel. Used by tests to simulate SIGINT/SIGTERM.
func WithSignalChannel(ch chan os.Signal) Option {
	return func(r *Runner) {
		r.signalCh = ch
	}
}

// New constructs a Runner. A nil logger uses slog.Default.
func New(cfg config.Config, logger *slog.Logger, components []Component, opts ...Option) *Runner {
	if logger == nil {
		logger = slog.Default()
	}
	r := &Runner{
		cfg:        cfg,
		log:        logger,
		components: append([]Component(nil), components...),
		notify:     signal.Notify,
		stopNotify: signal.Stop,
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Run starts all components and blocks until ctx is canceled or a termination
// signal is received. Shutdown uses the configured timeout.
func (r *Runner) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	started, err := r.startAll(ctx)
	if err != nil {
		return err
	}

	sigCh := r.signalCh
	if sigCh == nil {
		sigCh = make(chan os.Signal, 1)
		r.notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		defer r.stopNotify(sigCh)
	}

	r.log.Info("chronicle started",
		"http_addr", r.cfg.Server.HTTPAddr,
		"grpc_addr", r.cfg.Server.GRPCAddr,
		"otlp_grpc_addr", r.cfg.OTLP.GRPCAddr,
		"data_dir", r.cfg.Storage.DataDir,
	)

	select {
	case <-ctx.Done():
		r.log.Info("shutdown requested", "reason", ctx.Err())
	case sig := <-sigCh:
		r.log.Info("shutdown requested", "signal", sig.String())
	}

	return r.stopAll(started)
}

func (r *Runner) startAll(ctx context.Context) ([]Component, error) {
	started := make([]Component, 0, len(r.components))
	for _, c := range r.components {
		r.log.Info("starting component", "component", c.Name())
		if err := c.Start(ctx); err != nil {
			stopErr := r.stopAll(started)
			startErr := fmt.Errorf("start component %s: %w", c.Name(), err)
			if stopErr != nil {
				return started, errors.Join(startErr, stopErr)
			}
			return started, startErr
		}
		started = append(started, c)
	}
	return started, nil
}

func (r *Runner) stopAll(started []Component) error {
	timeout := r.cfg.Server.ShutdownTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var (
		mu   sync.Mutex
		errs []error
	)
	for i := len(started) - 1; i >= 0; i-- {
		c := started[i]
		r.log.Info("stopping component", "component", c.Name())
		if err := c.Stop(ctx); err != nil {
			r.log.Error("component stop failed", "component", c.Name(), "error", err)
			mu.Lock()
			errs = append(errs, fmt.Errorf("stop component %s: %w", c.Name(), err))
			mu.Unlock()
		}
	}
	if ctx.Err() != nil && len(errs) == 0 {
		return fmt.Errorf("shutdown timed out after %s", timeout)
	}
	return errors.Join(errs...)
}
