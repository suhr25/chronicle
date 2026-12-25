package app

import (
	"context"
	"errors"
	"log/slog"

	"github.com/suhr25/chronicle/internal/metrics"
)

// Metrics registers scrape-time collectors and readiness checks for the
// running Chronicle components.
type Metrics struct {
	store  *Storage
	ingest *Ingest
	tail   *Tail
	alert  *Alert
	http   *HTTPServer
	log    *slog.Logger
}

// NewMetrics constructs a metrics component. HTTP should start after collectors
// and readiness checks are registered.
func NewMetrics(store *Storage, ingest *Ingest, tail *Tail, alert *Alert, httpServer *HTTPServer, logger *slog.Logger) *Metrics {
	if logger == nil {
		logger = slog.Default()
	}
	return &Metrics{
		store:  store,
		ingest: ingest,
		tail:   tail,
		alert:  alert,
		http:   httpServer,
		log:    logger,
	}
}

// Name implements Component.
func (m *Metrics) Name() string { return "metrics" }

// Start implements Component.
func (m *Metrics) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.http == nil {
		return errors.New("metrics requires http")
	}

	reg := m.http.Metrics()
	health := m.http.Health()
	started := health.StartedAt()
	metrics.RegisterCollectors(reg, metrics.Sources{
		Started: started,
		Storage: m.storageSnapshot,
		Ingest:  m.ingestSnapshot,
		Tail:    m.tailSnapshot,
		Alert:   m.alertSnapshot,
	})
	m.registerChecks(health)
	m.log.Info("metrics collectors registered")
	return nil
}

// Stop implements Component.
func (m *Metrics) Stop(context.Context) error { return nil }

func (m *Metrics) registerChecks(health *metrics.HealthChecker) {
	if health == nil {
		return
	}
	health.Register("storage", func() error {
		if m.store == nil || m.store.Engine() == nil {
			return errors.New("storage is not open")
		}
		return nil
	})
	health.Register("ingest", func() error {
		if m.ingest == nil || m.ingest.Ingester() == nil || !m.ingest.Ingester().Accepting() {
			return errors.New("ingest is not accepting")
		}
		return nil
	})
	health.Register("tail", func() error {
		if m.tail == nil || m.tail.Broker() == nil {
			return errors.New("live tail is not running")
		}
		return nil
	})
	health.Register("alert", func() error {
		if m.alert == nil || m.alert.Engine() == nil || !m.alert.Engine().Running() {
			return errors.New("alert engine is not running")
		}
		return nil
	})
}

func (m *Metrics) storageSnapshot() (metrics.StorageSnapshot, bool) {
	if m.store == nil {
		return metrics.StorageSnapshot{}, false
	}
	eng := m.store.Engine()
	if eng == nil {
		return metrics.StorageSnapshot{}, false
	}
	stats := eng.Stats()
	return metrics.StorageSnapshot{
		BlocksTotal:     float64(stats.BlockCount),
		BlocksBytes:     float64(stats.DiskBytes),
		MemtableRecords: float64(stats.MemtableRecords),
		MemtableBytes:   float64(stats.MemtableBytes),
		WALBytes:        float64(stats.WALBytes),
		FlushesTotal:    float64(stats.FlushesTotal),
		Compactions:     float64(stats.CompactionsTotal),
		ExpiredBlocks:   float64(stats.ExpiredBlocksTotal),
	}, true
}

func (m *Metrics) ingestSnapshot() (metrics.IngestSnapshot, bool) {
	if m.ingest == nil {
		return metrics.IngestSnapshot{}, false
	}
	pipeline := m.ingest.Ingester()
	if pipeline == nil {
		return metrics.IngestSnapshot{}, false
	}
	stats := pipeline.Stats()
	return metrics.IngestSnapshot{
		LogsAccepted:  float64(stats.AcceptedLogs),
		SpansAccepted: float64(stats.AcceptedSpans),
		Rejected:      float64(stats.RejectedRequests),
		QueueDepth:    float64(stats.QueueDepth),
	}, true
}

func (m *Metrics) tailSnapshot() (metrics.TailSnapshot, bool) {
	if m.tail == nil {
		return metrics.TailSnapshot{}, false
	}
	broker := m.tail.Broker()
	if broker == nil {
		return metrics.TailSnapshot{}, false
	}
	stats := broker.Stats()
	return metrics.TailSnapshot{
		Subscribers: float64(stats.Subscribers),
		Published:   float64(stats.Published),
		Delivered:   float64(stats.Delivered),
		Dropped:     float64(stats.Dropped),
	}, true
}

func (m *Metrics) alertSnapshot() (metrics.AlertSnapshot, bool) {
	if m.alert == nil {
		return metrics.AlertSnapshot{}, false
	}
	engine := m.alert.Engine()
	if engine == nil {
		return metrics.AlertSnapshot{}, false
	}
	stats := engine.Stats()
	return metrics.AlertSnapshot{
		RulesTotal:     float64(stats.RulesTotal),
		RulesEnabled:   float64(stats.RulesEnabled),
		Firing:         float64(stats.AlertsFiring),
		Pending:        float64(stats.AlertsPending),
		Evaluations:    float64(stats.EvaluationsTotal),
		WebhooksSent:   float64(stats.WebhooksSent),
		WebhooksFailed: float64(stats.WebhooksFailed),
	}, true
}
