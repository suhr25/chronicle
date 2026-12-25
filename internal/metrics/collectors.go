package metrics

import (
	"runtime"
	"time"
)

const (
	metricStorageBlocksTotal     = "chronicle_storage_blocks_total"
	metricStorageBlocksBytes     = "chronicle_storage_blocks_bytes"
	metricStorageMemtableRecords = "chronicle_storage_memtable_records"
	metricStorageMemtableBytes   = "chronicle_storage_memtable_bytes"
	metricStorageWALBytes        = "chronicle_storage_wal_bytes"
	metricStorageFlushes         = "chronicle_storage_flushes_total"
	metricStorageCompactions     = "chronicle_storage_compactions_total"
	metricStorageExpired         = "chronicle_storage_expired_blocks_total"

	metricIngestLogs     = "chronicle_ingest_logs_accepted_total"
	metricIngestSpans    = "chronicle_ingest_spans_accepted_total"
	metricIngestRejected = "chronicle_ingest_rejected_total"
	metricIngestQueue    = "chronicle_ingest_queue_depth"

	metricTailSubscribers = "chronicle_tail_subscribers_active"
	metricTailPublished   = "chronicle_tail_events_published_total"
	metricTailDelivered   = "chronicle_tail_events_delivered_total"
	metricTailDropped     = "chronicle_tail_events_dropped_total"

	metricAlertRulesTotal   = "chronicle_alert_rules_total"
	metricAlertRulesEnabled = "chronicle_alert_rules_enabled"
	metricAlertFiring       = "chronicle_alert_firing"
	metricAlertPending      = "chronicle_alert_pending"
	metricAlertEvals        = "chronicle_alert_evaluations_total"
	metricAlertWebhooksSent = "chronicle_alert_webhooks_sent_total"
	metricAlertWebhooksFail = "chronicle_alert_webhooks_failed_total"

	metricProcessUptime = "chronicle_process_uptime_seconds"
	metricGoroutines    = "go_goroutines"
	metricMemAlloc      = "go_memstats_alloc_bytes"
	metricMemHeapInuse  = "go_memstats_heap_inuse_bytes"
	metricMemGC         = "go_memstats_gc_completed_total"
)

// StorageSnapshot is a scrape-time view of storage.Engine.Stats.
type StorageSnapshot struct {
	BlocksTotal     float64
	BlocksBytes     float64
	MemtableRecords float64
	MemtableBytes   float64
	WALBytes        float64
	FlushesTotal    float64
	Compactions     float64
	ExpiredBlocks   float64
}

// IngestSnapshot is a scrape-time view of ingest.Ingester.Stats.
type IngestSnapshot struct {
	LogsAccepted  float64
	SpansAccepted float64
	Rejected      float64
	QueueDepth    float64
}

// TailSnapshot is a scrape-time view of tail.Broker.Stats.
type TailSnapshot struct {
	Subscribers float64
	Published   float64
	Delivered   float64
	Dropped     float64
}

// AlertSnapshot is a scrape-time view of alert.Engine.Stats.
type AlertSnapshot struct {
	RulesTotal     float64
	RulesEnabled   float64
	Firing         float64
	Pending        float64
	Evaluations    float64
	WebhooksSent   float64
	WebhooksFailed float64
}

// Sources supplies live subsystem snapshots. Nil callbacks are skipped so
// collectors can be registered before every component has started.
type Sources struct {
	Storage func() (StorageSnapshot, bool)
	Ingest  func() (IngestSnapshot, bool)
	Tail    func() (TailSnapshot, bool)
	Alert   func() (AlertSnapshot, bool)
	Started time.Time
	Now     func() time.Time
}

// RegisterCollectors attaches scrape-time collectors for Chronicle subsystems
// and the Go runtime.
func RegisterCollectors(r *Registry, src Sources) {
	if r == nil {
		return
	}
	if src.Now == nil {
		src.Now = time.Now
	}
	if src.Started.IsZero() {
		src.Started = src.Now()
	}
	r.AddCollector(func() {
		collectStorage(r, src)
		collectIngest(r, src)
		collectTail(r, src)
		collectAlert(r, src)
		collectRuntime(r, src)
	})
}

func collectStorage(r *Registry, src Sources) {
	if src.Storage == nil {
		return
	}
	snap, ok := src.Storage()
	if !ok {
		return
	}
	r.Gauge(metricStorageBlocksTotal, "Number of on-disk storage blocks.", nil, snap.BlocksTotal)
	r.Gauge(metricStorageBlocksBytes, "On-disk storage block bytes.", nil, snap.BlocksBytes)
	r.Gauge(metricStorageMemtableRecords, "Records currently held in memtables.", nil, snap.MemtableRecords)
	r.Gauge(metricStorageMemtableBytes, "Bytes currently held in memtables.", nil, snap.MemtableBytes)
	r.Gauge(metricStorageWALBytes, "Current write-ahead log size in bytes.", nil, snap.WALBytes)
	r.SetCounter(metricStorageFlushes, "Total successful memtable flushes.", nil, snap.FlushesTotal)
	r.SetCounter(metricStorageCompactions, "Total completed compaction runs.", nil, snap.Compactions)
	r.SetCounter(metricStorageExpired, "Total blocks removed by retention.", nil, snap.ExpiredBlocks)
}

func collectIngest(r *Registry, src Sources) {
	if src.Ingest == nil {
		return
	}
	snap, ok := src.Ingest()
	if !ok {
		return
	}
	r.SetCounter(metricIngestLogs, "Total log records accepted by ingest.", nil, snap.LogsAccepted)
	r.SetCounter(metricIngestSpans, "Total spans accepted by ingest.", nil, snap.SpansAccepted)
	r.SetCounter(metricIngestRejected, "Total ingest requests rejected.", nil, snap.Rejected)
	r.Gauge(metricIngestQueue, "Records currently queued for ingest flush.", nil, snap.QueueDepth)
}

func collectTail(r *Registry, src Sources) {
	if src.Tail == nil {
		return
	}
	snap, ok := src.Tail()
	if !ok {
		return
	}
	r.Gauge(metricTailSubscribers, "Active live-tail subscribers.", nil, snap.Subscribers)
	r.SetCounter(metricTailPublished, "Total events published to the live-tail broker.", nil, snap.Published)
	r.SetCounter(metricTailDelivered, "Total events delivered to live-tail subscribers.", nil, snap.Delivered)
	r.SetCounter(metricTailDropped, "Total live-tail events dropped for slow consumers.", nil, snap.Dropped)
}

func collectAlert(r *Registry, src Sources) {
	if src.Alert == nil {
		return
	}
	snap, ok := src.Alert()
	if !ok {
		return
	}
	r.Gauge(metricAlertRulesTotal, "Configured alert rules.", nil, snap.RulesTotal)
	r.Gauge(metricAlertRulesEnabled, "Enabled alert rules.", nil, snap.RulesEnabled)
	r.Gauge(metricAlertFiring, "Alert series currently firing.", nil, snap.Firing)
	r.Gauge(metricAlertPending, "Alert series currently pending.", nil, snap.Pending)
	r.SetCounter(metricAlertEvals, "Total alert rule evaluations.", nil, snap.Evaluations)
	r.SetCounter(metricAlertWebhooksSent, "Total alert webhooks sent.", nil, snap.WebhooksSent)
	r.SetCounter(metricAlertWebhooksFail, "Total alert webhook delivery failures.", nil, snap.WebhooksFailed)
}

func collectRuntime(r *Registry, src Sources) {
	now := src.Now()
	uptime := now.Sub(src.Started).Seconds()
	if uptime < 0 {
		uptime = 0
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	r.Gauge(metricProcessUptime, "Seconds since the process started.", nil, uptime)
	r.Gauge(metricGoroutines, "Number of goroutines that currently exist.", nil, float64(runtime.NumGoroutine()))
	r.Gauge(metricMemAlloc, "Bytes of allocated heap objects.", nil, float64(mem.Alloc))
	r.Gauge(metricMemHeapInuse, "Bytes in in-use heap spans.", nil, float64(mem.HeapInuse))
	r.SetCounter(metricMemGC, "Completed garbage collection cycles.", nil, float64(mem.NumGC))
}
