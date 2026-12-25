package config

import (
	"fmt"
	"time"

	"gopkg.in/yaml.v3"
)

// durationNode unmarshals Go duration strings such as "15s" or "168h".
type durationNode struct {
	value time.Duration
}

func (d *durationNode) UnmarshalYAML(value *yaml.Node) error {
	if value == nil || value.Kind != yaml.ScalarNode {
		return fmt.Errorf("duration must be a string such as \"15s\"")
	}
	parsed, err := time.ParseDuration(value.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", value.Value, err)
	}
	d.value = parsed
	return nil
}

type rawConfig struct {
	Server  rawServerConfig  `yaml:"server"`
	Storage rawStorageConfig `yaml:"storage"`
	Ingest  rawIngestConfig  `yaml:"ingest"`
	OTLP    rawOTLPConfig    `yaml:"otlp"`
	Logging LoggingConfig    `yaml:"logging"`
}

type rawOTLPConfig struct {
	GRPCAddr        *string   `yaml:"grpc_addr"`
	GRPCEnabled     *bool     `yaml:"grpc_enabled"`
	MaxRecvMsgBytes *ByteSize `yaml:"max_recv_msg_bytes"`
}

type rawServerConfig struct {
	HTTPAddr        *string       `yaml:"http_addr"`
	GRPCAddr        *string       `yaml:"grpc_addr"`
	ReadTimeout     *durationNode `yaml:"read_timeout"`
	WriteTimeout    *durationNode `yaml:"write_timeout"`
	IdleTimeout     *durationNode `yaml:"idle_timeout"`
	ShutdownTimeout *durationNode `yaml:"shutdown_timeout"`
	EnablePprof     *bool         `yaml:"enable_pprof"`
}

type rawIngestConfig struct {
	MaxBodyBytes    *ByteSize     `yaml:"max_body_bytes"`
	MaxBatchSize    *int          `yaml:"max_batch_size"`
	QueueCapacity   *int          `yaml:"queue_capacity"`
	QueueDepth      *int          `yaml:"queue_depth"`
	RateLimitPerSec *int          `yaml:"rate_limit_per_sec"`
	RateLimit       *int          `yaml:"rate_limit"`
	RateLimitBurst  *int          `yaml:"rate_limit_burst"`
	FlushInterval   *durationNode `yaml:"flush_interval"`
}

type rawStorageConfig struct {
	DataDir               *string       `yaml:"data_dir"`
	WALSyncMode           *string       `yaml:"wal_sync_mode"`
	MemtableSize          *ByteSize     `yaml:"memtable_size"`
	Retention             *durationNode `yaml:"retention"`
	CompactionInterval    *durationNode `yaml:"compaction_interval"`
	CompactionMinBlocks   *int          `yaml:"compaction_min_blocks"`
	CompactionMaxBlocks   *int          `yaml:"compaction_max_blocks"`
	CompactionTargetBytes *ByteSize     `yaml:"compaction_target_bytes"`
	CompactionMaxSpan     *durationNode `yaml:"compaction_max_span"`
}

func applyRaw(cfg *Config, raw rawConfig) {
	if raw.Server.HTTPAddr != nil {
		cfg.Server.HTTPAddr = *raw.Server.HTTPAddr
	}
	if raw.Server.GRPCAddr != nil {
		cfg.Server.GRPCAddr = *raw.Server.GRPCAddr
	}
	if raw.Server.ReadTimeout != nil {
		cfg.Server.ReadTimeout = raw.Server.ReadTimeout.value
	}
	if raw.Server.WriteTimeout != nil {
		cfg.Server.WriteTimeout = raw.Server.WriteTimeout.value
	}
	if raw.Server.IdleTimeout != nil {
		cfg.Server.IdleTimeout = raw.Server.IdleTimeout.value
	}
	if raw.Server.ShutdownTimeout != nil {
		cfg.Server.ShutdownTimeout = raw.Server.ShutdownTimeout.value
	}
	if raw.Server.EnablePprof != nil {
		cfg.Server.EnablePprof = *raw.Server.EnablePprof
	}
	if raw.Storage.DataDir != nil {
		cfg.Storage.DataDir = *raw.Storage.DataDir
	}
	if raw.Storage.WALSyncMode != nil {
		cfg.Storage.WALSyncMode = *raw.Storage.WALSyncMode
	}
	if raw.Storage.MemtableSize != nil {
		cfg.Storage.MemtableSize = *raw.Storage.MemtableSize
	}
	if raw.Storage.Retention != nil {
		cfg.Storage.Retention = raw.Storage.Retention.value
	}
	if raw.Storage.CompactionInterval != nil {
		cfg.Storage.CompactionInterval = raw.Storage.CompactionInterval.value
	}
	if raw.Storage.CompactionMinBlocks != nil {
		cfg.Storage.CompactionMinBlocks = *raw.Storage.CompactionMinBlocks
	}
	if raw.Storage.CompactionMaxBlocks != nil {
		cfg.Storage.CompactionMaxBlocks = *raw.Storage.CompactionMaxBlocks
	}
	if raw.Storage.CompactionTargetBytes != nil {
		cfg.Storage.CompactionTargetBytes = *raw.Storage.CompactionTargetBytes
	}
	if raw.Storage.CompactionMaxSpan != nil {
		cfg.Storage.CompactionMaxSpan = raw.Storage.CompactionMaxSpan.value
	}
	if raw.Ingest.MaxBodyBytes != nil {
		cfg.Ingest.MaxBodyBytes = *raw.Ingest.MaxBodyBytes
	}
	if raw.Ingest.MaxBatchSize != nil {
		cfg.Ingest.MaxBatchSize = *raw.Ingest.MaxBatchSize
	}
	if raw.Ingest.QueueCapacity != nil {
		cfg.Ingest.QueueCapacity = *raw.Ingest.QueueCapacity
	}
	if raw.Ingest.QueueDepth != nil {
		cfg.Ingest.QueueDepth = *raw.Ingest.QueueDepth
		if raw.Ingest.QueueCapacity == nil {
			cfg.Ingest.QueueCapacity = *raw.Ingest.QueueDepth
		}
	}
	if raw.Ingest.RateLimitPerSec != nil {
		cfg.Ingest.RateLimitPerSec = *raw.Ingest.RateLimitPerSec
	}
	if raw.Ingest.RateLimit != nil {
		cfg.Ingest.RateLimit = *raw.Ingest.RateLimit
		if raw.Ingest.RateLimitPerSec == nil {
			cfg.Ingest.RateLimitPerSec = *raw.Ingest.RateLimit
		}
	}
	if raw.Ingest.RateLimitBurst != nil {
		cfg.Ingest.RateLimitBurst = *raw.Ingest.RateLimitBurst
	}
	if raw.Ingest.FlushInterval != nil {
		cfg.Ingest.FlushInterval = raw.Ingest.FlushInterval.value
	}
	if raw.OTLP.GRPCAddr != nil {
		cfg.OTLP.GRPCAddr = *raw.OTLP.GRPCAddr
	}
	if raw.OTLP.GRPCEnabled != nil {
		cfg.OTLP.GRPCEnabled = *raw.OTLP.GRPCEnabled
	}
	if raw.OTLP.MaxRecvMsgBytes != nil {
		cfg.OTLP.MaxRecvMsgBytes = *raw.OTLP.MaxRecvMsgBytes
	}
	cfg.Logging.Level = firstNonEmpty(raw.Logging.Level, cfg.Logging.Level)
	cfg.Logging.Format = firstNonEmpty(raw.Logging.Format, cfg.Logging.Format)
}

func firstNonEmpty(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}
