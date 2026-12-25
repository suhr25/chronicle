package ingest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

type jobKind int

const (
	jobLogs jobKind = iota
	jobSpans
)

type job struct {
	kind  jobKind
	logs  []model.LogEntry
	spans []model.Span
	bytes int64
	done  chan error
}

// Ingester admits validated batches, applies backpressure, and flushes records
// to a Writer through a bounded worker pool.
type Ingester struct {
	cfg    Config
	writer Writer
	limit  *tokenBucket

	jobs chan *job

	queuedRecords atomic.Int64
	queuedBytes   atomic.Int64
	closed        atomic.Bool
	started       atomic.Bool

	stats counters

	wg     sync.WaitGroup
	stopCh chan struct{}
	admit  sync.Mutex

	listenerMu sync.RWMutex
	listener   Listener
}

// Listener receives records after they have been accepted into storage.
// Implementations must return quickly and must not retain the provided slices
// without cloning; the ingest pipeline reuses those buffers after the call.
type Listener interface {
	OnLogsAccepted(entries []model.LogEntry)
	OnSpansAccepted(spans []model.Span)
}

// SetListener registers a non-blocking accept listener. A nil listener clears
// the current registration. The listener is invoked after a successful flush.
func (ing *Ingester) SetListener(l Listener) {
	ing.listenerMu.Lock()
	ing.listener = l
	ing.listenerMu.Unlock()
}

func (ing *Ingester) currentListener() Listener {
	ing.listenerMu.RLock()
	defer ing.listenerMu.RUnlock()
	return ing.listener
}

// New constructs an Ingester. The caller must invoke Start before Submit.
func New(cfg Config, writer Writer) (*Ingester, error) {
	if writer == nil {
		return nil, fmt.Errorf("%w: writer is required", ErrInvalidConfig)
	}
	normalized, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Ingester{
		cfg:    normalized,
		writer: writer,
		limit:  newTokenBucket(normalized.RateLimitPerSec, normalized.RateLimitBurst),
		jobs:   make(chan *job, normalized.QueueCapacity),
		stopCh: make(chan struct{}),
	}, nil
}

// Start launches flush workers. Start is idempotent.
func (ing *Ingester) Start() {
	ing.admit.Lock()
	defer ing.admit.Unlock()
	if ing.closed.Load() {
		return
	}
	if !ing.started.CompareAndSwap(false, true) {
		return
	}
	for i := 0; i < ing.cfg.Workers; i++ {
		ing.wg.Add(1)
		go ing.loop()
	}
}

// Config returns the normalized ingest configuration.
func (ing *Ingester) Config() Config {
	return ing.cfg
}

// Stats returns a snapshot of ingest counters.
func (ing *Ingester) Stats() Stats {
	if ing == nil {
		return Stats{}
	}
	stats := ing.stats.snapshot()
	stats.QueueDepth = ing.queuedRecords.Load()
	return stats
}

// Accepting reports whether the pipeline is started and still admitting work.
func (ing *Ingester) Accepting() bool {
	return ing != nil && ing.started.Load() && !ing.closed.Load()
}

// SubmitLogs admits logs into the bounded queue and waits until they are flushed.
func (ing *Ingester) SubmitLogs(ctx context.Context, entries []model.LogEntry, payloadBytes int64) error {
	return ing.submit(ctx, &job{kind: jobLogs, logs: entries, bytes: payloadBytes, done: make(chan error, 1)})
}

// SubmitSpans admits spans into the bounded queue and waits until they are flushed.
func (ing *Ingester) SubmitSpans(ctx context.Context, spans []model.Span, payloadBytes int64) error {
	return ing.submit(ctx, &job{kind: jobSpans, spans: spans, bytes: payloadBytes, done: make(chan error, 1)})
}

func (ing *Ingester) submit(ctx context.Context, j *job) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !ing.started.Load() {
		ing.Start()
	}

	n := j.records()
	if n > ing.cfg.MaxBatchSize {
		return fmt.Errorf("%w: batch size %d exceeds max_batch_size %d", ErrInvalidPayload, n, ing.cfg.MaxBatchSize)
	}

	if ok, wait := ing.limit.Allow(max(n, 1)); !ok {
		ing.stats.rateLimited.Add(1)
		ing.stats.rejectedRequests.Add(1)
		return &limitError{err: ErrRateLimited, retryAfter: wait}
	}

	ing.admit.Lock()
	if ing.closed.Load() {
		ing.admit.Unlock()
		return ErrClosed
	}
	if !ing.tryAcquire(n, j.bytes) {
		ing.admit.Unlock()
		ing.stats.backpressure.Add(1)
		ing.stats.rejectedRequests.Add(1)
		return &limitError{err: ErrBackpressure, retryAfter: time.Second}
	}

	select {
	case ing.jobs <- j:
		ing.admit.Unlock()
	default:
		ing.release(n, j.bytes)
		ing.admit.Unlock()
		ing.stats.backpressure.Add(1)
		ing.stats.rejectedRequests.Add(1)
		return &limitError{err: ErrBackpressure, retryAfter: time.Second}
	}

	select {
	case err := <-j.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (ing *Ingester) tryAcquire(records int, bytes int64) bool {
	if records < 0 {
		records = 0
	}
	if bytes < 0 {
		bytes = 0
	}
	for {
		curRecords := ing.queuedRecords.Load()
		curBytes := ing.queuedBytes.Load()
		if int(curRecords)+records > ing.cfg.QueueCapacity {
			return false
		}
		if curBytes+bytes > ing.cfg.maxInFlightBytes() {
			return false
		}
		if ing.queuedRecords.CompareAndSwap(curRecords, curRecords+int64(records)) {
			if ing.queuedBytes.CompareAndSwap(curBytes, curBytes+bytes) {
				return true
			}
			ing.queuedRecords.Add(-int64(records))
		}
	}
}

func (ing *Ingester) release(records int, bytes int64) {
	ing.queuedRecords.Add(-int64(records))
	ing.queuedBytes.Add(-bytes)
}

func (ing *Ingester) loop() {
	defer ing.wg.Done()

	ticker := time.NewTicker(ing.cfg.FlushInterval)
	defer ticker.Stop()

	var (
		logs        []model.LogEntry
		spans       []model.Span
		pending     []*job
		heldRecords int
		heldBytes   int64
	)

	flush := func() {
		if len(pending) == 0 {
			return
		}
		err := ing.flush(logs, spans)
		if err == nil {
			ing.stats.bytesIngested.Add(heldBytes)
		}
		for _, j := range pending {
			j.done <- err
		}
		ing.release(heldRecords, heldBytes)
		logs = logs[:0]
		spans = spans[:0]
		pending = pending[:0]
		heldRecords = 0
		heldBytes = 0
	}

	accept := func(j *job) {
		pending = append(pending, j)
		heldRecords += j.records()
		heldBytes += j.bytes
		if j.kind == jobLogs {
			logs = append(logs, j.logs...)
		} else {
			spans = append(spans, j.spans...)
		}
		if len(logs)+len(spans) >= ing.cfg.MaxBatchSize {
			flush()
		}
	}

	for {
		select {
		case <-ing.stopCh:
			ing.drain(accept, flush)
			return
		case j := <-ing.jobs:
			accept(j)
		case <-ticker.C:
			flush()
		}
	}
}

func (ing *Ingester) drain(accept func(*job), flush func()) {
	for {
		select {
		case j := <-ing.jobs:
			accept(j)
		default:
			flush()
			return
		}
	}
}

func (ing *Ingester) flush(logs []model.LogEntry, spans []model.Span) error {
	ctx := context.Background()
	if len(logs) > 0 {
		if err := ing.writer.AppendLogs(ctx, logs); err != nil {
			return err
		}
		ing.stats.acceptedLogs.Add(int64(len(logs)))
		if listener := ing.currentListener(); listener != nil {
			listener.OnLogsAccepted(logs)
		}
	}
	if len(spans) > 0 {
		if err := ing.writer.AppendSpans(ctx, spans); err != nil {
			return err
		}
		ing.stats.acceptedSpans.Add(int64(len(spans)))
		if listener := ing.currentListener(); listener != nil {
			listener.OnSpansAccepted(spans)
		}
	}
	return nil
}

// Close stops admission, drains queued batches, and waits for workers to exit.
func (ing *Ingester) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ing.admit.Lock()
	if !ing.closed.CompareAndSwap(false, true) {
		ing.admit.Unlock()
		return nil
	}
	started := ing.started.Load()
	ing.admit.Unlock()
	if !started {
		return nil
	}
	close(ing.stopCh)

	done := make(chan struct{})
	go func() {
		ing.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (j *job) records() int {
	if j.kind == jobLogs {
		return len(j.logs)
	}
	return len(j.spans)
}

type limitError struct {
	err        error
	retryAfter time.Duration
}

func (e *limitError) Error() string { return e.err.Error() }
func (e *limitError) Unwrap() error { return e.err }

func retryAfterSeconds(err error) int {
	var lim *limitError
	if errors.As(err, &lim) && lim.retryAfter > 0 {
		sec := int((lim.retryAfter + time.Second - 1) / time.Second)
		if sec < 1 {
			return 1
		}
		return sec
	}
	return 1
}
