package memtable

import (
	"errors"
	"sort"
	"sync"

	"github.com/suhr25/chronicle/internal/model"
)

// Manager owns one active mutable Table and an ordered queue of frozen
// Snapshots awaiting flush.
type Manager struct {
	mu     sync.RWMutex
	opts   Options
	active *Table
	frozen []*Snapshot
	nextID uint64
}

// NewManager creates a Manager with an empty active Table.
func NewManager(opts Options) (*Manager, error) {
	normalized, err := opts.withDefaults()
	if err != nil {
		return nil, err
	}
	active, err := newTable(normalized, 1)
	if err != nil {
		return nil, err
	}
	return &Manager{
		opts:   normalized,
		active: active,
		nextID: 2,
	}, nil
}

// Active returns the current mutable table.
func (m *Manager) Active() *Table {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.active
}

// Frozen returns the snapshots awaiting flush, oldest first.
func (m *Manager) Frozen() []*Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.frozen) == 0 {
		return nil
	}
	out := make([]*Snapshot, len(m.frozen))
	copy(out, m.frozen)
	return out
}

// Rotate freezes the active table, enqueues the snapshot, and installs a new
// empty active table. The frozen snapshot is returned.
func (m *Manager) Rotate() *Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()

	snap := m.active.Freeze()
	m.frozen = append(m.frozen, snap)

	next, err := newTable(m.opts, m.nextID)
	if err != nil {
		// Options were already validated at construction; keep the frozen
		// table as active only if a replacement cannot be created.
		return snap
	}
	m.nextID++
	m.active = next
	return snap
}

// MarkFlushed removes the snapshot with id from the flush queue.
// Unknown identifiers are ignored.
func (m *Manager) MarkFlushed(id uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, snap := range m.frozen {
		if snap.ID == id {
			m.frozen = append(m.frozen[:i], m.frozen[i+1:]...)
			return
		}
	}
}

// InsertLog writes entry to the active table, retrying if a concurrent Rotate
// seals that table.
func (m *Manager) InsertLog(entry *model.LogEntry, lsn uint64) error {
	for {
		err := m.Active().InsertLog(entry, lsn)
		if errors.Is(err, ErrTableFrozen) {
			continue
		}
		return err
	}
}

// InsertSpan writes span to the active table, retrying if a concurrent Rotate
// seals that table.
func (m *Manager) InsertSpan(span *model.Span, lsn uint64) error {
	for {
		err := m.Active().InsertSpan(span, lsn)
		if errors.Is(err, ErrTableFrozen) {
			continue
		}
		return err
	}
}

// InsertBatch writes logs and spans to the active table, retrying if a
// concurrent Rotate seals that table.
func (m *Manager) InsertBatch(logs []*model.LogEntry, spans []*model.Span, lsn uint64) error {
	for {
		err := m.Active().InsertBatch(logs, spans, lsn)
		if errors.Is(err, ErrTableFrozen) {
			continue
		}
		return err
	}
}

// QueryLogs returns matching logs from frozen snapshots followed by the active table.
func (m *Manager) QueryLogs(filter LogFilter) []*model.LogEntry {
	frozen, active := m.view()
	unlimited := filter
	unlimited.Limit = 0
	var matched []*model.LogEntry
	for _, snap := range frozen {
		matched = append(matched, snap.QueryLogs(unlimited)...)
	}
	matched = append(matched, active.QueryLogs(unlimited)...)
	sort.Slice(matched, func(i, j int) bool {
		if matched[i].Timestamp != matched[j].Timestamp {
			return matched[i].Timestamp < matched[j].Timestamp
		}
		return matched[i].Body < matched[j].Body
	})
	if filter.Limit > 0 && len(matched) > filter.Limit {
		matched = matched[:filter.Limit]
	}
	if len(matched) == 0 {
		return nil
	}
	return matched
}

// QuerySpans returns matching spans from frozen snapshots followed by the active table.
func (m *Manager) QuerySpans(filter SpanFilter) []*model.Span {
	frozen, active := m.view()
	unlimited := filter
	unlimited.Limit = 0
	var matched []*model.Span
	for _, snap := range frozen {
		matched = append(matched, snap.QuerySpans(unlimited)...)
	}
	matched = append(matched, active.QuerySpans(unlimited)...)
	sort.Slice(matched, func(i, j int) bool {
		if matched[i].StartTime != matched[j].StartTime {
			return matched[i].StartTime < matched[j].StartTime
		}
		if cmp := compareTraceID(matched[i].TraceID, matched[j].TraceID); cmp != 0 {
			return cmp < 0
		}
		return compareSpanID(matched[i].SpanID, matched[j].SpanID) < 0
	})
	if filter.Limit > 0 && len(matched) > filter.Limit {
		matched = matched[:filter.Limit]
	}
	if len(matched) == 0 {
		return nil
	}
	return matched
}

// GetTrace returns spans for traceID from frozen snapshots and the active table.
func (m *Manager) GetTrace(traceID model.TraceID) []*model.Span {
	frozen, active := m.view()
	var out []*model.Span
	for _, snap := range frozen {
		out = append(out, snap.GetTrace(traceID)...)
	}
	out = append(out, active.GetTrace(traceID)...)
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

func (m *Manager) view() ([]*Snapshot, *Table) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	frozen := make([]*Snapshot, len(m.frozen))
	copy(frozen, m.frozen)
	return frozen, m.active
}
