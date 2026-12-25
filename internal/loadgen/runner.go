package loadgen

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Runner generates traffic and exports it to a Chronicle target.
type Runner struct {
	cfg Config
}

// New validates cfg and returns a Runner.
func New(cfg Config) (*Runner, error) {
	normalized, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Runner{cfg: normalized}, nil
}

// Config returns the normalized runner configuration.
func (r *Runner) Config() Config {
	if r == nil {
		return Config{}
	}
	return r.cfg
}

// Run generates traffic until cfg.Duration elapses or ctx is canceled.
// The returned Report is populated even when ctx is canceled.
func (r *Runner) Run(ctx context.Context) (Report, error) {
	if r == nil {
		return Report{}, fmt.Errorf("%w: runner is nil", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	exp, err := newExporter(r.cfg)
	if err != nil {
		return Report{}, err
	}
	defer func() { _ = exp.Close() }()

	stopCtx := ctx
	cancel := func() {}
	if r.cfg.Duration > 0 {
		stopCtx, cancel = context.WithTimeout(ctx, r.cfg.Duration)
	}
	defer cancel()

	stats := &runStats{}
	limiter := newRateLimiter(r.cfg.Rate)
	started := time.Now()

	var wg sync.WaitGroup
	wg.Add(r.cfg.Workers)
	for i := 0; i < r.cfg.Workers; i++ {
		workerID := i
		go func() {
			defer wg.Done()
			r.runWorker(stopCtx, ctx, workerID, exp, limiter, stats)
		}()
	}
	wg.Wait()

	report := stats.snapshot(r.cfg.Protocol, time.Since(started))
	if err := ctx.Err(); err != nil && r.cfg.Duration == 0 {
		return report, nil
	}
	return report, nil
}

// Run is a convenience wrapper around New and Runner.Run.
func Run(ctx context.Context, cfg Config) (Report, error) {
	runner, err := New(cfg)
	if err != nil {
		return Report{}, err
	}
	return runner.Run(ctx)
}

func (r *Runner) runWorker(stopCtx, exportCtx context.Context, workerID int, exp exporter, limiter *rateLimiter, stats *runStats) {
	rng := newRand(r.cfg.Seed, workerID)
	for {
		if stopCtx.Err() != nil || exportCtx.Err() != nil {
			return
		}
		if err := limiter.wait(stopCtx, r.cfg.BatchSize); err != nil {
			return
		}

		batch, err := GenerateBatch(rng, r.cfg, r.cfg.Now())
		if err != nil {
			return
		}

		for _, chunk := range chunkLogs(batch.Logs, maxExportRecords) {
			result, sendErr := exp.exportLogs(exportCtx, chunk)
			if sendErr != nil {
				if exportCtx.Err() != nil {
					return
				}
				stats.addFailure(result.bytes, result.latency)
				continue
			}
			stats.addSuccess(0, 0, len(chunk), result.bytes, result.latency)
		}
		for _, chunk := range chunkSpans(batch.Spans, maxExportRecords) {
			result, sendErr := exp.exportSpans(exportCtx, chunk)
			if sendErr != nil {
				if exportCtx.Err() != nil {
					return
				}
				stats.addFailure(result.bytes, result.latency)
				continue
			}
			stats.addSuccess(0, len(chunk), 0, result.bytes, result.latency)
		}
		stats.addTraces(len(batch.Traces))
	}
}

func (s *runStats) addTraces(n int) {
	s.mu.Lock()
	s.traces += int64(n)
	s.mu.Unlock()
}

type rateLimiter struct {
	rate float64
	mu   sync.Mutex
	next time.Time
}

func newRateLimiter(rate float64) *rateLimiter {
	return &rateLimiter{rate: rate}
}

func (l *rateLimiter) wait(ctx context.Context, traces int) error {
	if l == nil || l.rate <= 0 || traces <= 0 {
		return ctx.Err()
	}
	interval := time.Duration(float64(time.Second) * float64(traces) / l.rate)
	if interval <= 0 {
		return ctx.Err()
	}

	l.mu.Lock()
	now := time.Now()
	if l.next.IsZero() {
		l.next = now
	}
	waitUntil := l.next
	l.next = l.next.Add(interval)
	l.mu.Unlock()

	delay := time.Until(waitUntil)
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
