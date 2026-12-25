package metrics

import (
	"strings"
	"testing"
	"time"
)

func TestCollectorsSnapshotSubsystems(t *testing.T) {
	t.Parallel()

	reg := NewRegistry()
	started := time.Now().Add(-2 * time.Second)
	RegisterCollectors(reg, Sources{
		Started: started,
		Now:     time.Now,
		Storage: func() (StorageSnapshot, bool) {
			return StorageSnapshot{
				BlocksTotal:     3,
				BlocksBytes:     4096,
				MemtableRecords: 7,
				MemtableBytes:   128,
				WALBytes:        512,
				FlushesTotal:    2,
				Compactions:     1,
				ExpiredBlocks:   4,
			}, true
		},
		Ingest: func() (IngestSnapshot, bool) {
			return IngestSnapshot{LogsAccepted: 11, SpansAccepted: 5, Rejected: 2, QueueDepth: 3}, true
		},
		Tail: func() (TailSnapshot, bool) {
			return TailSnapshot{Subscribers: 2, Published: 9, Delivered: 8, Dropped: 1}, true
		},
		Alert: func() (AlertSnapshot, bool) {
			return AlertSnapshot{
				RulesTotal: 4, RulesEnabled: 3, Firing: 1, Pending: 2,
				Evaluations: 10, WebhooksSent: 6, WebhooksFailed: 1,
			}, true
		},
	})

	var buf strings.Builder
	if err := reg.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := buf.String()
	for _, want := range []string{
		"chronicle_storage_blocks_total 3",
		"chronicle_storage_blocks_bytes 4096",
		"chronicle_storage_memtable_records 7",
		"chronicle_storage_memtable_bytes 128",
		"chronicle_storage_wal_bytes 512",
		"chronicle_storage_flushes_total 2",
		"chronicle_storage_compactions_total 1",
		"chronicle_storage_expired_blocks_total 4",
		"chronicle_ingest_logs_accepted_total 11",
		"chronicle_ingest_spans_accepted_total 5",
		"chronicle_ingest_rejected_total 2",
		"chronicle_ingest_queue_depth 3",
		"chronicle_tail_subscribers_active 2",
		"chronicle_tail_events_published_total 9",
		"chronicle_tail_events_delivered_total 8",
		"chronicle_tail_events_dropped_total 1",
		"chronicle_alert_rules_total 4",
		"chronicle_alert_rules_enabled 3",
		"chronicle_alert_firing 1",
		"chronicle_alert_pending 2",
		"chronicle_alert_evaluations_total 10",
		"chronicle_alert_webhooks_sent_total 6",
		"chronicle_alert_webhooks_failed_total 1",
		"chronicle_process_uptime_seconds",
		"go_goroutines",
		"go_memstats_alloc_bytes",
		"go_memstats_heap_inuse_bytes",
		"go_memstats_gc_completed_total",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q\n%s", want, out)
		}
	}
}

func TestCollectorsSkipUnavailableSources(t *testing.T) {
	t.Parallel()

	reg := NewRegistry()
	RegisterCollectors(reg, Sources{
		Storage: func() (StorageSnapshot, bool) { return StorageSnapshot{}, false },
	})
	var buf strings.Builder
	if err := reg.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	if strings.Contains(buf.String(), "chronicle_storage_blocks_total") {
		t.Fatalf("unavailable storage should be omitted:\n%s", buf.String())
	}
	if !strings.Contains(buf.String(), "go_goroutines") {
		t.Fatalf("runtime metrics should still be present:\n%s", buf.String())
	}
}
