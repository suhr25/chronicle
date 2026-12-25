// Package config loads, overrides, and validates Chronicle runtime settings.
package config

import "time"

const (
	// WALSyncAlways fsyncs the WAL after every write.
	WALSyncAlways = "always"
	// WALSyncBatch fsyncs the WAL on a batch interval.
	WALSyncBatch = "batch"
	// WALSyncNone leaves fsync to the operating system.
	WALSyncNone = "none"
)

// Config is the root Chronicle configuration.
type Config struct {
	Server  ServerConfig  `yaml:"server"`
	Storage StorageConfig `yaml:"storage"`
	Ingest  IngestConfig  `yaml:"ingest"`
	OTLP    OTLPConfig    `yaml:"otlp"`
	Logging LoggingConfig `yaml:"logging"`
}

// ServerConfig controls HTTP/gRPC listeners and shutdown behavior.
type ServerConfig struct {
	HTTPAddr        string        `yaml:"http_addr"`
	GRPCAddr        string        `yaml:"grpc_addr"`
	ReadTimeout     time.Duration `yaml:"read_timeout"`
	WriteTimeout    time.Duration `yaml:"write_timeout"`
	IdleTimeout     time.Duration `yaml:"idle_timeout"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
	EnablePprof     bool          `yaml:"enable_pprof"`
}

// StorageConfig controls local persistence.
type StorageConfig struct {
	DataDir               string        `yaml:"data_dir"`
	WALSyncMode           string        `yaml:"wal_sync_mode"`
	MemtableSize          ByteSize      `yaml:"memtable_size"`
	Retention             time.Duration `yaml:"retention"`
	CompactionInterval    time.Duration `yaml:"compaction_interval"`
	CompactionMinBlocks   int           `yaml:"compaction_min_blocks"`
	CompactionMaxBlocks   int           `yaml:"compaction_max_blocks"`
	CompactionTargetBytes ByteSize      `yaml:"compaction_target_bytes"`
	CompactionMaxSpan     time.Duration `yaml:"compaction_max_span"`
}

// IngestConfig controls ingest admission, payload limits, and flush cadence.
type IngestConfig struct {
	MaxBodyBytes    ByteSize      `yaml:"max_body_bytes"`
	MaxBatchSize    int           `yaml:"max_batch_size"`
	QueueCapacity   int           `yaml:"queue_capacity"`
	QueueDepth      int           `yaml:"queue_depth"`
	RateLimitPerSec int           `yaml:"rate_limit_per_sec"`
	RateLimit       int           `yaml:"rate_limit"`
	RateLimitBurst  int           `yaml:"rate_limit_burst"`
	FlushInterval   time.Duration `yaml:"flush_interval"`
}

// OTLPConfig controls the OpenTelemetry Protocol gRPC receiver.
type OTLPConfig struct {
	GRPCAddr        string   `yaml:"grpc_addr"`
	GRPCEnabled     bool     `yaml:"grpc_enabled"`
	MaxRecvMsgBytes ByteSize `yaml:"max_recv_msg_bytes"`
}

// LoggingConfig controls process logs.
type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// Overrides are optional CLI flag values. Nil fields are left unchanged.
type Overrides struct {
	HTTPAddr    *string
	GRPCAddr    *string
	DataDir     *string
	LogLevel    *string
	LogFormat   *string
	EnablePprof *bool
}

// Default returns a fully populated configuration with production-safe defaults.
func Default() Config {
	return Config{
		Server: ServerConfig{
			HTTPAddr:        ":8080",
			GRPCAddr:        ":9090",
			ReadTimeout:     15 * time.Second,
			WriteTimeout:    15 * time.Second,
			IdleTimeout:     60 * time.Second,
			ShutdownTimeout: 30 * time.Second,
		},
		Storage: StorageConfig{
			DataDir:               "./data",
			WALSyncMode:           WALSyncBatch,
			MemtableSize:          64 << 20, // 64MiB
			Retention:             168 * time.Hour,
			CompactionInterval:    5 * time.Minute,
			CompactionMinBlocks:   2,
			CompactionMaxBlocks:   8,
			CompactionTargetBytes: 64 << 20,
			CompactionMaxSpan:     24 * time.Hour,
		},
		Ingest: IngestConfig{
			MaxBodyBytes:    4 << 20, // 4MiB
			MaxBatchSize:    1000,
			QueueCapacity:   10000,
			QueueDepth:      10000,
			RateLimitPerSec: 0,
			RateLimit:       0,
			RateLimitBurst:  0,
			FlushInterval:   50 * time.Millisecond,
		},
		OTLP: OTLPConfig{
			GRPCAddr:        ":4317",
			GRPCEnabled:     true,
			MaxRecvMsgBytes: 4 << 20, // 4MiB
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "json",
		},
	}
}
