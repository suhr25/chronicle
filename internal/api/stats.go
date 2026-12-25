package api

import (
	"net/http"

	"github.com/suhr25/chronicle/internal/ingest"
	"github.com/suhr25/chronicle/internal/storage"
)

type storageStatsJSON struct {
	BlockCount          int    `json:"block_count"`
	DiskBytes           int64  `json:"disk_bytes"`
	ActiveMemtableBytes int64  `json:"active_memtable_bytes"`
	FrozenMemtableBytes int64  `json:"frozen_memtable_bytes"`
	LogCount            int64  `json:"log_count"`
	SpanCount           int64  `json:"span_count"`
	LastFlushedLSN      uint64 `json:"last_flushed_lsn"`
}

type ingestStatsJSON struct {
	AcceptedLogs     int64 `json:"accepted_logs"`
	AcceptedSpans    int64 `json:"accepted_spans"`
	RejectedRequests int64 `json:"rejected_requests"`
	RateLimited      int64 `json:"rate_limited"`
	Backpressure     int64 `json:"backpressure"`
	BytesIngested    int64 `json:"bytes_ingested"`
}

type telemetryResponse struct {
	Storage storageStatsJSON `json:"storage"`
	Ingest  ingestStatsJSON  `json:"ingest"`
}

func (s *Server) handleStats(w http.ResponseWriter, _ *http.Request) {
	var storeStats storage.EngineStats
	if s != nil && s.store != nil {
		storeStats = s.store.Stats()
	}
	var ingestStats ingest.Stats
	if s != nil && s.ingest != nil {
		ingestStats = s.ingest.Stats()
	}
	writeJSON(w, http.StatusOK, telemetryResponse{
		Storage: storageStatsJSON{
			BlockCount:          storeStats.BlockCount,
			DiskBytes:           storeStats.DiskBytes,
			ActiveMemtableBytes: storeStats.ActiveMemtableBytes,
			FrozenMemtableBytes: storeStats.FrozenMemtableBytes,
			LogCount:            storeStats.LogCount,
			SpanCount:           storeStats.SpanCount,
			LastFlushedLSN:      storeStats.LastFlushedLSN,
		},
		Ingest: ingestStatsJSON{
			AcceptedLogs:     ingestStats.AcceptedLogs,
			AcceptedSpans:    ingestStats.AcceptedSpans,
			RejectedRequests: ingestStats.RejectedRequests,
			RateLimited:      ingestStats.RateLimited,
			Backpressure:     ingestStats.Backpressure,
			BytesIngested:    ingestStats.BytesIngested,
		},
	})
}
