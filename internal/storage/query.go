package storage

import "github.com/suhr25/chronicle/internal/model"

// LogQuery selects log entries from memtables and on-disk blocks.
// A zero Start or End leaves that bound open. Limit 0 returns every match.
type LogQuery struct {
	Start           int64
	End             int64
	MinSeverity     *model.Severity
	Service         string
	Labels          model.Labels
	MessageContains string
	Limit           int
}

// SpanQuery selects spans from memtables and on-disk blocks.
// A zero Start or End leaves that bound open. A zero TraceID matches any
// trace. Limit 0 returns every match.
type SpanQuery struct {
	Start       int64
	End         int64
	TraceID     model.TraceID
	Service     string
	Operation   string
	MinDuration int64
	StatusCode  *model.SpanStatusCode
	Limit       int
}

// EngineStats is a snapshot of storage occupancy and flush progress.
type EngineStats struct {
	BlockCount          int
	DiskBytes           int64
	ActiveMemtableBytes int64
	FrozenMemtableBytes int64
	MemtableRecords     int64
	MemtableBytes       int64
	WALBytes            int64
	FlushesTotal        uint64
	CompactionsTotal    int64
	ExpiredBlocksTotal  int64
	LogCount            int64
	SpanCount           int64
	LastFlushedLSN      uint64
}
