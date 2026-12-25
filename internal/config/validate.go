package config

import (
	"fmt"
	"net"
	"strings"
)

// Validate checks that cfg is internally consistent and returns a descriptive error.
func (c Config) Validate() error {
	var errs []string

	if err := validateListenAddr("server.http_addr", c.Server.HTTPAddr); err != nil {
		errs = append(errs, err.Error())
	}
	if err := validateListenAddr("server.grpc_addr", c.Server.GRPCAddr); err != nil {
		errs = append(errs, err.Error())
	}
	if c.Server.HTTPAddr != "" && c.Server.HTTPAddr == c.Server.GRPCAddr {
		errs = append(errs, "server.http_addr and server.grpc_addr must be different")
	}
	if c.OTLP.GRPCEnabled {
		if err := validateListenAddr("otlp.grpc_addr", c.OTLP.GRPCAddr); err != nil {
			errs = append(errs, err.Error())
		}
		if c.OTLP.GRPCAddr != "" && c.OTLP.GRPCAddr == c.Server.HTTPAddr {
			errs = append(errs, "otlp.grpc_addr and server.http_addr must be different")
		}
		if c.OTLP.GRPCAddr != "" && c.OTLP.GRPCAddr == c.Server.GRPCAddr {
			errs = append(errs, "otlp.grpc_addr and server.grpc_addr must be different")
		}
	}
	if c.OTLP.MaxRecvMsgBytes <= 0 {
		errs = append(errs, "otlp.max_recv_msg_bytes must be greater than 0")
	}
	if c.Server.ReadTimeout <= 0 {
		errs = append(errs, "server.read_timeout must be greater than 0")
	}
	if c.Server.WriteTimeout <= 0 {
		errs = append(errs, "server.write_timeout must be greater than 0")
	}
	if c.Server.IdleTimeout <= 0 {
		errs = append(errs, "server.idle_timeout must be greater than 0")
	}
	if c.Server.ShutdownTimeout <= 0 {
		errs = append(errs, "server.shutdown_timeout must be greater than 0")
	}

	if strings.TrimSpace(c.Storage.DataDir) == "" {
		errs = append(errs, "storage.data_dir must not be empty")
	}
	switch strings.ToLower(strings.TrimSpace(c.Storage.WALSyncMode)) {
	case WALSyncAlways, WALSyncBatch, WALSyncNone:
	default:
		errs = append(errs, fmt.Sprintf("storage.wal_sync_mode %q is invalid: must be one of always, batch, none", c.Storage.WALSyncMode))
	}
	if c.Storage.MemtableSize <= 0 {
		errs = append(errs, "storage.memtable_size must be greater than 0")
	}
	if c.Storage.Retention <= 0 {
		errs = append(errs, "storage.retention must be greater than 0")
	}
	if c.Storage.CompactionInterval < 0 {
		errs = append(errs, "storage.compaction_interval must be greater than or equal to 0")
	}
	if c.Storage.CompactionMinBlocks <= 0 {
		errs = append(errs, "storage.compaction_min_blocks must be greater than 0")
	}
	if c.Storage.CompactionMaxBlocks <= 0 {
		errs = append(errs, "storage.compaction_max_blocks must be greater than 0")
	}
	if c.Storage.CompactionMaxBlocks < c.Storage.CompactionMinBlocks {
		errs = append(errs, "storage.compaction_max_blocks must be greater than or equal to compaction_min_blocks")
	}
	if c.Storage.CompactionTargetBytes <= 0 {
		errs = append(errs, "storage.compaction_target_bytes must be greater than 0")
	}
	if c.Storage.CompactionMaxSpan < 0 {
		errs = append(errs, "storage.compaction_max_span must be greater than or equal to 0")
	}

	if c.Ingest.MaxBodyBytes <= 0 {
		errs = append(errs, "ingest.max_body_bytes must be greater than 0")
	}
	if c.Ingest.MaxBatchSize <= 0 {
		errs = append(errs, "ingest.max_batch_size must be greater than 0")
	}
	if c.Ingest.QueueCapacity <= 0 && c.Ingest.QueueDepth <= 0 {
		errs = append(errs, "ingest.queue_capacity must be greater than 0")
	}
	if c.Ingest.RateLimitPerSec < 0 {
		errs = append(errs, "ingest.rate_limit_per_sec must be greater than or equal to 0")
	}
	if c.Ingest.RateLimit < 0 {
		errs = append(errs, "ingest.rate_limit must be greater than or equal to 0")
	}
	if c.Ingest.RateLimitBurst < 0 {
		errs = append(errs, "ingest.rate_limit_burst must be greater than or equal to 0")
	}
	if c.Ingest.FlushInterval <= 0 {
		errs = append(errs, "ingest.flush_interval must be greater than 0")
	}

	switch strings.ToLower(strings.TrimSpace(c.Logging.Level)) {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Sprintf("logging.level %q is invalid: must be one of debug, info, warn, error", c.Logging.Level))
	}
	switch strings.ToLower(strings.TrimSpace(c.Logging.Format)) {
	case "json", "text":
	default:
		errs = append(errs, fmt.Sprintf("logging.format %q is invalid: must be one of json, text", c.Logging.Format))
	}

	if len(errs) > 0 {
		return fmt.Errorf("invalid configuration: %s", strings.Join(errs, "; "))
	}
	return nil
}

func validateListenAddr(field, addr string) error {
	if strings.TrimSpace(addr) == "" {
		return fmt.Errorf("%s must not be empty", field)
	}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return fmt.Errorf("%s %q is invalid: %w", field, addr, err)
	}
	return nil
}
