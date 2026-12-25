package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const envPrefix = "CHRONICLE_"

func applyEnv(cfg *Config) error {
	var errs []string

	setString := func(key string, dest *string) {
		if v, ok := lookupEnv(key); ok {
			*dest = v
		}
	}
	setDuration := func(key string, dest *time.Duration) {
		v, ok := lookupEnv(key)
		if !ok {
			return
		}
		parsed, err := time.ParseDuration(v)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s%s: invalid duration %q", envPrefix, key, v))
			return
		}
		*dest = parsed
	}
	setInt := func(key string, dest *int) {
		v, ok := lookupEnv(key)
		if !ok {
			return
		}
		parsed, err := strconv.Atoi(v)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s%s: invalid integer %q", envPrefix, key, v))
			return
		}
		*dest = parsed
	}
	setByteSize := func(key string, dest *ByteSize) {
		v, ok := lookupEnv(key)
		if !ok {
			return
		}
		parsed, err := ParseByteSize(v)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s%s: %v", envPrefix, key, err))
			return
		}
		*dest = parsed
	}

	// Short aliases matching CLI flag names. Fully qualified keys win.
	setString("HTTP_ADDR", &cfg.Server.HTTPAddr)
	setString("GRPC_ADDR", &cfg.Server.GRPCAddr)
	setString("DATA_DIR", &cfg.Storage.DataDir)
	setString("LOG_LEVEL", &cfg.Logging.Level)
	setString("LOG_FORMAT", &cfg.Logging.Format)

	setString("SERVER_HTTP_ADDR", &cfg.Server.HTTPAddr)
	setString("SERVER_GRPC_ADDR", &cfg.Server.GRPCAddr)
	setDuration("SERVER_READ_TIMEOUT", &cfg.Server.ReadTimeout)
	setDuration("SERVER_WRITE_TIMEOUT", &cfg.Server.WriteTimeout)
	setDuration("SERVER_IDLE_TIMEOUT", &cfg.Server.IdleTimeout)
	setDuration("SERVER_SHUTDOWN_TIMEOUT", &cfg.Server.ShutdownTimeout)

	setString("STORAGE_DATA_DIR", &cfg.Storage.DataDir)
	setString("STORAGE_WAL_SYNC_MODE", &cfg.Storage.WALSyncMode)
	setByteSize("STORAGE_MEMTABLE_SIZE", &cfg.Storage.MemtableSize)
	setDuration("STORAGE_RETENTION", &cfg.Storage.Retention)
	setDuration("STORAGE_COMPACTION_INTERVAL", &cfg.Storage.CompactionInterval)
	setInt("STORAGE_COMPACTION_MIN_BLOCKS", &cfg.Storage.CompactionMinBlocks)
	setInt("STORAGE_COMPACTION_MAX_BLOCKS", &cfg.Storage.CompactionMaxBlocks)
	setByteSize("STORAGE_COMPACTION_TARGET_BYTES", &cfg.Storage.CompactionTargetBytes)
	setDuration("STORAGE_COMPACTION_MAX_SPAN", &cfg.Storage.CompactionMaxSpan)

	setInt("INGEST_MAX_BATCH_SIZE", &cfg.Ingest.MaxBatchSize)
	setInt("INGEST_QUEUE_DEPTH", &cfg.Ingest.QueueDepth)
	setInt("INGEST_RATE_LIMIT", &cfg.Ingest.RateLimit)

	setString("LOGGING_LEVEL", &cfg.Logging.Level)
	setString("LOGGING_FORMAT", &cfg.Logging.Format)

	if len(errs) > 0 {
		return fmt.Errorf("invalid environment configuration: %s", strings.Join(errs, "; "))
	}
	return nil
}

func lookupEnv(key string) (string, bool) {
	v, ok := os.LookupEnv(envPrefix + key)
	if !ok {
		return "", false
	}
	return strings.TrimSpace(v), true
}
