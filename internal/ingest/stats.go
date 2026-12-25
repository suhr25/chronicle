package ingest

import "sync/atomic"

// Stats is a snapshot of ingest admission and flush counters.
type Stats struct {
	AcceptedLogs     int64
	AcceptedSpans    int64
	RejectedRequests int64
	RateLimited      int64
	Backpressure     int64
	BytesIngested    int64
	QueueDepth       int64
}

type counters struct {
	acceptedLogs     atomic.Int64
	acceptedSpans    atomic.Int64
	rejectedRequests atomic.Int64
	rateLimited      atomic.Int64
	backpressure     atomic.Int64
	bytesIngested    atomic.Int64
}

func (c *counters) snapshot() Stats {
	return Stats{
		AcceptedLogs:     c.acceptedLogs.Load(),
		AcceptedSpans:    c.acceptedSpans.Load(),
		RejectedRequests: c.rejectedRequests.Load(),
		RateLimited:      c.rateLimited.Load(),
		Backpressure:     c.backpressure.Load(),
		BytesIngested:    c.bytesIngested.Load(),
	}
}
