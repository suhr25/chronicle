package compaction

import "sync"

// Counters is a snapshot of compaction and retention activity.
type Counters struct {
	Runs            int64
	BlocksCompacted int64
	BlocksProduced  int64
	BlocksExpired   int64
	BytesReclaimed  int64
	Errors          int64
}

// Stats tracks compaction runs, rewritten blocks, expiration, reclaimed
// bytes, and errors. Stats is safe for concurrent use.
type Stats struct {
	mu sync.Mutex
	c  Counters
}

// Snapshot returns a copy of the current counters.
func (s *Stats) Snapshot() Counters {
	if s == nil {
		return Counters{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.c
}

// AddRun records one compaction pass that rewrote sources into produced blocks.
func (s *Stats) AddRun(sources, produced int, bytesReclaimed int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.c.Runs++
	s.c.BlocksCompacted += int64(sources)
	s.c.BlocksProduced += int64(produced)
	if bytesReclaimed > 0 {
		s.c.BytesReclaimed += bytesReclaimed
	}
}

// AddExpired records blocks removed by TTL retention.
func (s *Stats) AddExpired(n int, bytesReclaimed int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.c.BlocksExpired += int64(n)
	if bytesReclaimed > 0 {
		s.c.BytesReclaimed += bytesReclaimed
	}
}

// AddError records a failed compaction or retention operation.
func (s *Stats) AddError() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.c.Errors++
}
