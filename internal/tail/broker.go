package tail

import (
	"sync"
	"sync/atomic"

	"github.com/suhr25/chronicle/internal/model"
)

const defaultBufferSize = 256

// Kind identifies the record carried by an Event.
type Kind string

// Event kinds delivered to subscribers.
const (
	KindLog  Kind = "log"
	KindSpan Kind = "span"
)

// Event is a cloned log or span delivered to a subscriber.
type Event struct {
	Kind Kind
	Log  model.LogEntry
	Span model.Span
}

// Options configures Broker buffer capacity.
type Options struct {
	// BufferSize is the per-subscriber channel capacity. Zero selects 256.
	BufferSize int
}

// Stats is a snapshot of broker counters.
type Stats struct {
	Subscribers int    `json:"subscribers"`
	Published   uint64 `json:"published"`
	Delivered   uint64 `json:"delivered"`
	Dropped     uint64 `json:"dropped"`
}

// Broker is a thread-safe live fan-out hub. Publish never blocks on slow
// subscribers; overflow increments drop counters instead.
type Broker struct {
	bufferSize int

	mu     sync.RWMutex
	subs   map[uint64]*Subscriber
	nextID uint64
	closed bool

	published atomic.Uint64
	delivered atomic.Uint64
	dropped   atomic.Uint64
}

// Subscriber is a live tail consumer with a bounded event channel.
type Subscriber struct {
	id     uint64
	broker *Broker
	ch     chan Event

	mu     sync.RWMutex
	filter Filter

	dropped atomic.Uint64
	closed  atomic.Bool
}

// NewBroker constructs a Broker. A non-positive BufferSize selects 256.
func NewBroker(opts Options) *Broker {
	size := opts.BufferSize
	if size <= 0 {
		size = defaultBufferSize
	}
	return &Broker{
		bufferSize: size,
		subs:       make(map[uint64]*Subscriber),
	}
}

// Subscribe registers a subscriber for filter. The returned channel is closed
// on Unsubscribe or Broker.Close.
func (b *Broker) Subscribe(filter Filter) (*Subscriber, error) {
	if b == nil {
		return nil, ErrNilBroker
	}
	if filter.Target == "" {
		filter.Target = TargetLogs
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	b.nextID++
	sub := &Subscriber{
		id:     b.nextID,
		broker: b,
		ch:     make(chan Event, b.bufferSize),
		filter: filter,
	}
	b.subs[sub.id] = sub
	return sub, nil
}

// Unsubscribe removes sub and closes its channel. Unsubscribe is idempotent.
func (b *Broker) Unsubscribe(sub *Subscriber) {
	if b == nil || sub == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.removeLocked(sub)
}

func (b *Broker) removeLocked(sub *Subscriber) {
	if _, ok := b.subs[sub.id]; !ok {
		return
	}
	delete(b.subs, sub.id)
	sub.closeChannel()
}

// C returns the subscriber event channel.
func (s *Subscriber) C() <-chan Event {
	if s == nil {
		return nil
	}
	return s.ch
}

// Dropped returns the number of events dropped for this subscriber.
func (s *Subscriber) Dropped() uint64 {
	if s == nil {
		return 0
	}
	return s.dropped.Load()
}

// Filter returns a copy of the subscriber's current filter.
func (s *Subscriber) Filter() Filter {
	if s == nil {
		return Filter{}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.filter
}

// SetFilter replaces the subscriber filter. The broker uses the new predicate
// for subsequent Publish calls.
func (s *Subscriber) SetFilter(filter Filter) {
	if s == nil {
		return
	}
	if filter.Target == "" {
		filter.Target = TargetLogs
	}
	s.mu.Lock()
	s.filter = filter
	s.mu.Unlock()
}

func (s *Subscriber) closeChannel() {
	if s.closed.CompareAndSwap(false, true) {
		close(s.ch)
	}
}

func (s *Subscriber) currentFilter() Filter {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.filter
}

// OnLogsAccepted implements ingest.Listener.
func (b *Broker) OnLogsAccepted(entries []model.LogEntry) {
	b.PublishLogs(entries)
}

// OnSpansAccepted implements ingest.Listener.
func (b *Broker) OnSpansAccepted(spans []model.Span) {
	b.PublishSpans(spans)
}

// PublishLogs fans accepted logs out to matching subscribers without blocking.
func (b *Broker) PublishLogs(entries []model.LogEntry) {
	if b == nil || len(entries) == 0 {
		return
	}
	b.published.Add(uint64(len(entries)))

	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || len(b.subs) == 0 {
		return
	}
	for i := range entries {
		entry := entries[i].Clone()
		event := Event{Kind: KindLog, Log: entry}
		for _, sub := range b.subs {
			if !sub.currentFilter().matchLog(&entry) {
				continue
			}
			b.deliver(sub, event)
		}
	}
}

// PublishSpans fans accepted spans out to matching subscribers without blocking.
func (b *Broker) PublishSpans(spans []model.Span) {
	if b == nil || len(spans) == 0 {
		return
	}
	b.published.Add(uint64(len(spans)))

	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || len(b.subs) == 0 {
		return
	}
	for i := range spans {
		span := spans[i].Clone()
		event := Event{Kind: KindSpan, Span: span}
		for _, sub := range b.subs {
			if !sub.currentFilter().matchSpan(&span) {
				continue
			}
			b.deliver(sub, event)
		}
	}
}

func (b *Broker) deliver(sub *Subscriber, event Event) {
	select {
	case sub.ch <- event:
		b.delivered.Add(1)
	default:
		sub.dropped.Add(1)
		b.dropped.Add(1)
	}
}

// Stats returns a snapshot of subscriber and delivery counters.
func (b *Broker) Stats() Stats {
	if b == nil {
		return Stats{}
	}
	b.mu.RLock()
	n := len(b.subs)
	b.mu.RUnlock()
	return Stats{
		Subscribers: n,
		Published:   b.published.Load(),
		Delivered:   b.delivered.Load(),
		Dropped:     b.dropped.Load(),
	}
}

// Close unblocks every subscriber by closing its channel. Close is idempotent.
func (b *Broker) Close() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	for _, sub := range b.subs {
		sub.closeChannel()
	}
	b.subs = make(map[uint64]*Subscriber)
}
