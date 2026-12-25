package memtable

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

type storedLog struct {
	entry model.LogEntry
	lsn   uint64
}

type storedSpan struct {
	span model.Span
	lsn  uint64
}

type shard struct {
	mu     sync.RWMutex
	logs   []storedLog
	spans  []storedSpan
	traces map[model.TraceID][]int
}

// Table is a sharded, concurrent in-memory write buffer.
type Table struct {
	mu     sync.RWMutex
	opts   Options
	id     uint64
	mask   uint64
	shards []shard

	frozen atomic.Bool
	snap   *Snapshot

	bytes     atomic.Int64
	logCount  atomic.Int64
	spanCount atomic.Int64
	minTime   atomic.Int64
	maxTime   atomic.Int64
	minLSN    atomic.Uint64
	maxLSN    atomic.Uint64
	hasData   atomic.Bool

	createdAt  time.Time
	firstWrite atomic.Int64
	now        func() time.Time
}

// New creates an empty Table from opts.
func New(opts Options) (*Table, error) {
	return newTable(opts, 1)
}

func newTable(opts Options, id uint64) (*Table, error) {
	normalized, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}
	t := &Table{
		opts:      normalized,
		id:        id,
		mask:      uint64(normalized.ShardCount - 1),
		shards:    make([]shard, normalized.ShardCount),
		createdAt: time.Now(),
		now:       time.Now,
	}
	t.minTime.Store(math.MaxInt64)
	t.maxTime.Store(math.MinInt64)
	t.minLSN.Store(math.MaxUint64)
	for i := range t.shards {
		t.shards[i].traces = make(map[model.TraceID][]int)
	}
	return t, nil
}

// ID returns the table identifier assigned at creation.
func (t *Table) ID() uint64 {
	return t.id
}

// Options returns the normalized options used by t.
func (t *Table) Options() Options {
	return t.opts
}

// Frozen reports whether t has been sealed by Freeze.
func (t *Table) Frozen() bool {
	return t.frozen.Load()
}

// Bytes returns the approximate memory footprint of stored records.
func (t *Table) Bytes() int64 {
	return t.bytes.Load()
}

// LogCount returns the number of stored log entries.
func (t *Table) LogCount() int64 {
	return t.logCount.Load()
}

// SpanCount returns the number of stored spans.
func (t *Table) SpanCount() int64 {
	return t.spanCount.Load()
}

// MinTime returns the smallest record timestamp, or 0 when empty.
func (t *Table) MinTime() int64 {
	if !t.hasData.Load() {
		return 0
	}
	return t.minTime.Load()
}

// MaxTime returns the largest record timestamp, or 0 when empty.
func (t *Table) MaxTime() int64 {
	if !t.hasData.Load() {
		return 0
	}
	return t.maxTime.Load()
}

// MinLSN returns the smallest stored LSN, or 0 when empty.
func (t *Table) MinLSN() uint64 {
	if !t.hasData.Load() {
		return 0
	}
	return t.minLSN.Load()
}

// MaxLSN returns the largest stored LSN, or 0 when empty.
func (t *Table) MaxLSN() uint64 {
	if !t.hasData.Load() {
		return 0
	}
	return t.maxLSN.Load()
}

// ShouldFlush reports whether t has reached MaxBytes, or MaxAge when non-empty.
func (t *Table) ShouldFlush() bool {
	if t.Bytes() >= t.opts.MaxBytes {
		return true
	}
	if t.opts.MaxAge <= 0 || !t.hasData.Load() {
		return false
	}
	start := t.firstWrite.Load()
	if start == 0 {
		start = t.createdAt.UnixNano()
	}
	return t.now().UnixNano()-start >= t.opts.MaxAge.Nanoseconds()
}

// InsertLog clones entry and stores it under lsn.
func (t *Table) InsertLog(entry *model.LogEntry, lsn uint64) error {
	if entry == nil {
		return ErrNilRecord
	}
	cloned := canonicalizeLog(entry)
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.frozen.Load() {
		return ErrTableFrozen
	}
	t.insertLogLocked(&cloned, lsn)
	return nil
}

// InsertSpan clones span and stores it under lsn.
func (t *Table) InsertSpan(span *model.Span, lsn uint64) error {
	if span == nil {
		return ErrNilRecord
	}
	cloned := canonicalizeSpan(span)
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.frozen.Load() {
		return ErrTableFrozen
	}
	t.insertSpanLocked(&cloned, lsn)
	return nil
}

// InsertBatch clones and stores logs followed by spans under lsn.
// The table is left unchanged when any record is nil.
func (t *Table) InsertBatch(logs []*model.LogEntry, spans []*model.Span, lsn uint64) error {
	clonedLogs := make([]model.LogEntry, len(logs))
	for i, entry := range logs {
		if entry == nil {
			return fmt.Errorf("%w: log at index %d", ErrNilRecord, i)
		}
		clonedLogs[i] = canonicalizeLog(entry)
	}
	clonedSpans := make([]model.Span, len(spans))
	for i, span := range spans {
		if span == nil {
			return fmt.Errorf("%w: span at index %d", ErrNilRecord, i)
		}
		clonedSpans[i] = canonicalizeSpan(span)
	}

	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.frozen.Load() {
		return ErrTableFrozen
	}
	for i := range clonedLogs {
		t.insertLogLocked(&clonedLogs[i], lsn)
	}
	for i := range clonedSpans {
		t.insertSpanLocked(&clonedSpans[i], lsn)
	}
	return nil
}

func (t *Table) insertLogLocked(entry *model.LogEntry, lsn uint64) {
	idx := logShardIndex(entry, t.mask)
	sh := &t.shards[idx]
	sh.mu.Lock()
	sh.logs = append(sh.logs, storedLog{entry: *entry, lsn: lsn})
	sh.mu.Unlock()

	t.bytes.Add(logFootprint(entry))
	t.logCount.Add(1)
	t.observe(entry.Timestamp, lsn)
}

func (t *Table) insertSpanLocked(span *model.Span, lsn uint64) {
	idx := spanShardIndex(span.TraceID, t.mask)
	sh := &t.shards[idx]
	sh.mu.Lock()
	pos := len(sh.spans)
	sh.spans = append(sh.spans, storedSpan{span: *span, lsn: lsn})
	sh.traces[span.TraceID] = append(sh.traces[span.TraceID], pos)
	sh.mu.Unlock()

	t.bytes.Add(spanFootprint(span))
	t.spanCount.Add(1)
	t.observe(span.StartTime, lsn)
	if span.EndTime > span.StartTime {
		t.observeTime(span.EndTime)
	}
}

func (t *Table) observe(ts int64, lsn uint64) {
	t.hasData.Store(true)
	t.observeTime(ts)
	updateMinUint64(&t.minLSN, lsn)
	updateMaxUint64(&t.maxLSN, lsn)
	if t.firstWrite.Load() == 0 {
		t.firstWrite.CompareAndSwap(0, t.now().UnixNano())
	}
}

func (t *Table) observeTime(ts int64) {
	updateMinInt64(&t.minTime, ts)
	updateMaxInt64(&t.maxTime, ts)
}

// Freeze seals t against further writes and returns an immutable Snapshot.
// Subsequent Freeze calls return the same snapshot.
func (t *Table) Freeze() *Snapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.snap != nil {
		return t.snap
	}
	t.frozen.Store(true)
	t.snap = t.buildSnapshotLocked()
	return t.snap
}

func (t *Table) buildSnapshotLocked() *Snapshot {
	logN := int(t.logCount.Load())
	spanN := int(t.spanCount.Load())
	logs := make([]storedLog, 0, logN)
	spans := make([]storedSpan, 0, spanN)
	snapShards := make([]snapshotShard, len(t.shards))

	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.RLock()
		logs = append(logs, sh.logs...)
		spans = append(spans, sh.spans...)
		sh.mu.RUnlock()
	}

	sort.Slice(logs, func(i, j int) bool {
		if logs[i].entry.Timestamp != logs[j].entry.Timestamp {
			return logs[i].entry.Timestamp < logs[j].entry.Timestamp
		}
		if logs[i].lsn != logs[j].lsn {
			return logs[i].lsn < logs[j].lsn
		}
		return logs[i].entry.Fingerprint() < logs[j].entry.Fingerprint()
	})
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].span.StartTime != spans[j].span.StartTime {
			return spans[i].span.StartTime < spans[j].span.StartTime
		}
		if cmp := compareTraceID(spans[i].span.TraceID, spans[j].span.TraceID); cmp != 0 {
			return cmp < 0
		}
		if spans[i].lsn != spans[j].lsn {
			return spans[i].lsn < spans[j].lsn
		}
		return compareSpanID(spans[i].span.SpanID, spans[j].span.SpanID) < 0
	})

	// Rebuild per-shard trace indexes against the globally sorted span slice
	// so GetTrace can still jump to the owning shard.
	for i := range snapShards {
		snapShards[i].traces = make(map[model.TraceID][]int)
	}
	for i := range spans {
		idx := spanShardIndex(spans[i].span.TraceID, t.mask)
		id := spans[i].span.TraceID
		snapShards[idx].traces[id] = append(snapShards[idx].traces[id], i)
	}

	snap := &Snapshot{
		ID:        t.id,
		MinTime:   t.MinTime(),
		MaxTime:   t.MaxTime(),
		MinLSN:    t.MinLSN(),
		MaxLSN:    t.MaxLSN(),
		Bytes:     t.Bytes(),
		LogCount:  t.LogCount(),
		SpanCount: t.SpanCount(),
		mask:      t.mask,
		logs:      logs,
		spans:     spans,
		shards:    snapShards,
	}
	return snap
}

// QueryLogs returns cloned log entries matching filter, ordered by timestamp then LSN.
func (t *Table) QueryLogs(filter LogFilter) []*model.LogEntry {
	t.mu.RLock()
	defer t.mu.RUnlock()

	matched := make([]storedLog, 0)
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.RLock()
		for j := range sh.logs {
			if matchLog(&sh.logs[j].entry, filter) {
				matched = append(matched, sh.logs[j])
			}
		}
		sh.mu.RUnlock()
	}
	sort.Slice(matched, func(i, j int) bool {
		if matched[i].entry.Timestamp != matched[j].entry.Timestamp {
			return matched[i].entry.Timestamp < matched[j].entry.Timestamp
		}
		return matched[i].lsn < matched[j].lsn
	})
	return cloneLogPtrs(matched, filter.Limit)
}

// QuerySpans returns cloned spans matching filter, ordered by start time then TraceID.
func (t *Table) QuerySpans(filter SpanFilter) []*model.Span {
	t.mu.RLock()
	defer t.mu.RUnlock()

	matched := make([]storedSpan, 0)
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.RLock()
		for j := range sh.spans {
			if matchSpan(&sh.spans[j].span, filter) {
				matched = append(matched, sh.spans[j])
			}
		}
		sh.mu.RUnlock()
	}
	sort.Slice(matched, func(i, j int) bool {
		if matched[i].span.StartTime != matched[j].span.StartTime {
			return matched[i].span.StartTime < matched[j].span.StartTime
		}
		if cmp := compareTraceID(matched[i].span.TraceID, matched[j].span.TraceID); cmp != 0 {
			return cmp < 0
		}
		return matched[i].lsn < matched[j].lsn
	})
	return cloneSpanPtrs(matched, filter.Limit)
}

// GetTrace returns cloned spans for traceID, ordered by start time then SpanID.
func (t *Table) GetTrace(traceID model.TraceID) []*model.Span {
	if traceID.IsZero() {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()

	idx := spanShardIndex(traceID, t.mask)
	sh := &t.shards[idx]
	sh.mu.RLock()
	positions := sh.traces[traceID]
	out := make([]*model.Span, 0, len(positions))
	for _, pos := range positions {
		cloned := sh.spans[pos].span.Clone()
		out = append(out, &cloned)
	}
	sh.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		if out[i].StartTime != out[j].StartTime {
			return out[i].StartTime < out[j].StartTime
		}
		return compareSpanID(out[i].SpanID, out[j].SpanID) < 0
	})
	if len(out) == 0 {
		return nil
	}
	return out
}

func canonicalizeLog(entry *model.LogEntry) model.LogEntry {
	cloned := entry.Clone()
	cloned.Labels = cloned.Labels.Canonical()
	return cloned
}

func canonicalizeSpan(span *model.Span) model.Span {
	cloned := span.Clone()
	cloned.Labels = cloned.Labels.Canonical()
	return cloned
}

func compareSpanID(a, b model.SpanID) int {
	for i := 0; i < len(a); i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}

func updateMinInt64(dst *atomic.Int64, v int64) {
	for {
		cur := dst.Load()
		if v >= cur {
			return
		}
		if dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

func updateMaxInt64(dst *atomic.Int64, v int64) {
	for {
		cur := dst.Load()
		if v <= cur {
			return
		}
		if dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

func updateMinUint64(dst *atomic.Uint64, v uint64) {
	for {
		cur := dst.Load()
		if v >= cur {
			return
		}
		if dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

func updateMaxUint64(dst *atomic.Uint64, v uint64) {
	for {
		cur := dst.Load()
		if v <= cur {
			return
		}
		if dst.CompareAndSwap(cur, v) {
			return
		}
	}
}
