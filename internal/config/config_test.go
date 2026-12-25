package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDefaultIsValid(t *testing.T) {
	t.Parallel()

	cfg := Default()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config should be valid: %v", err)
	}
	if cfg.Server.HTTPAddr != ":8080" {
		t.Fatalf("HTTPAddr = %q, want :8080", cfg.Server.HTTPAddr)
	}
	if cfg.OTLP.GRPCAddr != ":4317" || !cfg.OTLP.GRPCEnabled || cfg.OTLP.MaxRecvMsgBytes != 4<<20 {
		t.Fatalf("OTLP defaults = %+v", cfg.OTLP)
	}
	if cfg.Storage.WALSyncMode != WALSyncBatch {
		t.Fatalf("WALSyncMode = %q, want %q", cfg.Storage.WALSyncMode, WALSyncBatch)
	}
	if cfg.Storage.MemtableSize != 64<<20 {
		t.Fatalf("MemtableSize = %d, want %d", cfg.Storage.MemtableSize, 64<<20)
	}
	if cfg.Server.EnablePprof {
		t.Fatal("EnablePprof should default to false")
	}
}

func TestLoadDefaultsWhenPathEmpty(t *testing.T) {
	cfg, err := Load("", Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Logging.Level != "info" {
		t.Fatalf("Logging.Level = %q, want info", cfg.Logging.Level)
	}
}

func TestLoadYAMLOverridesDefaults(t *testing.T) {
	path := writeTempConfig(t, `
server:
  http_addr: "127.0.0.1:18080"
  grpc_addr: "127.0.0.1:19090"
  read_timeout: 5s
  write_timeout: 6s
  idle_timeout: 7s
  shutdown_timeout: 8s
storage:
  data_dir: "/tmp/chronicle-test"
  wal_sync_mode: always
  memtable_size: 32MiB
  retention: 24h
ingest:
  max_body_bytes: 2MiB
  max_batch_size: 50
  queue_depth: 75
  rate_limit: 10
  rate_limit_burst: 20
  flush_interval: 25ms
logging:
  level: debug
  format: text
`)

	cfg, err := Load(path, Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Server.HTTPAddr != "127.0.0.1:18080" {
		t.Fatalf("HTTPAddr = %q", cfg.Server.HTTPAddr)
	}
	if cfg.Server.ReadTimeout != 5*time.Second {
		t.Fatalf("ReadTimeout = %s", cfg.Server.ReadTimeout)
	}
	if cfg.Storage.WALSyncMode != WALSyncAlways {
		t.Fatalf("WALSyncMode = %q", cfg.Storage.WALSyncMode)
	}
	if cfg.Storage.MemtableSize != 32<<20 {
		t.Fatalf("MemtableSize = %d, want %d", cfg.Storage.MemtableSize, 32<<20)
	}
	if cfg.Storage.Retention != 24*time.Hour {
		t.Fatalf("Retention = %s", cfg.Storage.Retention)
	}
	if cfg.Storage.CompactionInterval != Default().Storage.CompactionInterval {
		t.Fatalf("CompactionInterval = %s, want default", cfg.Storage.CompactionInterval)
	}
	if cfg.Ingest.MaxBodyBytes != 2<<20 {
		t.Fatalf("MaxBodyBytes = %d, want %d", cfg.Ingest.MaxBodyBytes, 2<<20)
	}
	if cfg.Ingest.MaxBatchSize != 50 || cfg.Ingest.QueueCapacity != 75 || cfg.Ingest.QueueDepth != 75 {
		t.Fatalf("ingest queue = %+v", cfg.Ingest)
	}
	if cfg.Ingest.RateLimitPerSec != 10 || cfg.Ingest.RateLimit != 10 || cfg.Ingest.RateLimitBurst != 20 {
		t.Fatalf("ingest rate = %+v", cfg.Ingest)
	}
	if cfg.Ingest.FlushInterval != 25*time.Millisecond {
		t.Fatalf("FlushInterval = %s", cfg.Ingest.FlushInterval)
	}
	if cfg.Logging.Level != "debug" || cfg.Logging.Format != "text" {
		t.Fatalf("logging = %+v", cfg.Logging)
	}
}

func TestLoadPartialYAMLKeepsDefaults(t *testing.T) {
	path := writeTempConfig(t, `
server:
  http_addr: "127.0.0.1:18081"
`)
	cfg, err := Load(path, Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Server.HTTPAddr != "127.0.0.1:18081" {
		t.Fatalf("HTTPAddr = %q", cfg.Server.HTTPAddr)
	}
	if cfg.Server.GRPCAddr != Default().Server.GRPCAddr {
		t.Fatalf("GRPCAddr = %q, want default", cfg.Server.GRPCAddr)
	}
	if cfg.Ingest.MaxBatchSize != Default().Ingest.MaxBatchSize {
		t.Fatalf("MaxBatchSize = %d, want default", cfg.Ingest.MaxBatchSize)
	}
}

func TestLoadExplicitZeroRateLimit(t *testing.T) {
	path := writeTempConfig(t, `
ingest:
  rate_limit: 0
`)
	cfg, err := Load(path, Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Ingest.RateLimit != 0 || cfg.Ingest.RateLimitPerSec != 0 {
		t.Fatalf("RateLimit = %d/%d, want 0", cfg.Ingest.RateLimit, cfg.Ingest.RateLimitPerSec)
	}
}

func TestLoadRejectsUnknownFields(t *testing.T) {
	path := writeTempConfig(t, `
server:
  http_addr: ":8080"
  unknown_field: true
`)
	_, err := Load(path, Overrides{})
	if err == nil {
		t.Fatal("expected error for unknown YAML field")
	}
	if !strings.Contains(err.Error(), "unknown_field") && !strings.Contains(err.Error(), "not found") {
		t.Fatalf("error %q should mention the unknown field", err)
	}
}

func TestLoadMissingFile(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "missing.yaml"), Overrides{})
	if err == nil {
		t.Fatal("expected error for missing file")
	}
	if !strings.Contains(err.Error(), "read config file") {
		t.Fatalf("error %q should mention reading the file", err)
	}
}

func TestLoadInvalidYAML(t *testing.T) {
	path := writeTempConfig(t, "server: [unterminated")
	_, err := Load(path, Overrides{})
	if err == nil {
		t.Fatal("expected error for invalid YAML")
	}
}

func TestLoadEmptyFileUsesDefaults(t *testing.T) {
	path := writeTempConfig(t, "")
	cfg, err := Load(path, Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Server.HTTPAddr != Default().Server.HTTPAddr {
		t.Fatalf("HTTPAddr = %q, want default", cfg.Server.HTTPAddr)
	}
}

func TestLoadEnablePprof(t *testing.T) {
	path := writeTempConfig(t, `
server:
  enable_pprof: true
`)
	cfg, err := Load(path, Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if !cfg.Server.EnablePprof {
		t.Fatal("EnablePprof = false, want true from YAML")
	}

	t.Setenv("CHRONICLE_ENABLE_PPROF", "false")
	cfg, err = Load(path, Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Server.EnablePprof {
		t.Fatal("EnablePprof = true, want env override false")
	}

	enabled := true
	cfg, err = Load("", Overrides{EnablePprof: &enabled})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if !cfg.Server.EnablePprof {
		t.Fatal("EnablePprof = false, want CLI override true")
	}
}

func TestEnvOverridesFileAndDefaults(t *testing.T) {
	path := writeTempConfig(t, `
server:
  http_addr: "127.0.0.1:18080"
logging:
  level: debug
`)
	t.Setenv("CHRONICLE_SERVER_HTTP_ADDR", "127.0.0.1:28080")
	t.Setenv("CHRONICLE_LOGGING_LEVEL", "warn")
	t.Setenv("CHRONICLE_STORAGE_MEMTABLE_SIZE", "8MiB")
	t.Setenv("CHRONICLE_SERVER_SHUTDOWN_TIMEOUT", "12s")
	t.Setenv("CHRONICLE_INGEST_QUEUE_DEPTH", "42")

	cfg, err := Load(path, Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Server.HTTPAddr != "127.0.0.1:28080" {
		t.Fatalf("HTTPAddr = %q, want env override", cfg.Server.HTTPAddr)
	}
	if cfg.Logging.Level != "warn" {
		t.Fatalf("Level = %q, want warn", cfg.Logging.Level)
	}
	if cfg.Storage.MemtableSize != 8<<20 {
		t.Fatalf("MemtableSize = %d", cfg.Storage.MemtableSize)
	}
	if cfg.Server.ShutdownTimeout != 12*time.Second {
		t.Fatalf("ShutdownTimeout = %s", cfg.Server.ShutdownTimeout)
	}
	if cfg.Ingest.QueueDepth != 42 {
		t.Fatalf("QueueDepth = %d", cfg.Ingest.QueueDepth)
	}
}

func TestLoadOTLPConfig(t *testing.T) {
	path := writeTempConfig(t, `
otlp:
  grpc_addr: "127.0.0.1:14317"
  grpc_enabled: false
  max_recv_msg_bytes: 2MiB
`)
	cfg, err := Load(path, Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.OTLP.GRPCAddr != "127.0.0.1:14317" {
		t.Fatalf("GRPCAddr = %q", cfg.OTLP.GRPCAddr)
	}
	if cfg.OTLP.GRPCEnabled {
		t.Fatal("expected grpc_enabled false")
	}
	if cfg.OTLP.MaxRecvMsgBytes != 2<<20 {
		t.Fatalf("MaxRecvMsgBytes = %d", cfg.OTLP.MaxRecvMsgBytes)
	}
}

func TestEnvOTLPOverrides(t *testing.T) {
	t.Setenv("CHRONICLE_OTLP_GRPC_ADDR", "127.0.0.1:24317")
	t.Setenv("CHRONICLE_OTLP_GRPC_ENABLED", "false")
	t.Setenv("CHRONICLE_OTLP_MAX_RECV_MSG_BYTES", "1MiB")

	cfg, err := Load("", Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.OTLP.GRPCAddr != "127.0.0.1:24317" || cfg.OTLP.GRPCEnabled || cfg.OTLP.MaxRecvMsgBytes != 1<<20 {
		t.Fatalf("OTLP env = %+v", cfg.OTLP)
	}
}

func TestLoadNewIngestKnobs(t *testing.T) {
	path := writeTempConfig(t, `
ingest:
  max_body_bytes: 1MiB
  queue_capacity: 32
  rate_limit_per_sec: 5
  rate_limit_burst: 8
  flush_interval: 10ms
`)
	cfg, err := Load(path, Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Ingest.MaxBodyBytes != 1<<20 {
		t.Fatalf("MaxBodyBytes = %d", cfg.Ingest.MaxBodyBytes)
	}
	if cfg.Ingest.QueueCapacity != 32 {
		t.Fatalf("QueueCapacity = %d", cfg.Ingest.QueueCapacity)
	}
	if cfg.Ingest.RateLimitPerSec != 5 || cfg.Ingest.RateLimitBurst != 8 {
		t.Fatalf("rate knobs = %+v", cfg.Ingest)
	}
	if cfg.Ingest.FlushInterval != 10*time.Millisecond {
		t.Fatalf("FlushInterval = %s", cfg.Ingest.FlushInterval)
	}
}

func TestEnvAliasesAndQualifiedKeys(t *testing.T) {
	t.Setenv("CHRONICLE_HTTP_ADDR", "127.0.0.1:18080")
	t.Setenv("CHRONICLE_SERVER_HTTP_ADDR", "127.0.0.1:28080")
	t.Setenv("CHRONICLE_LOG_FORMAT", "text")

	cfg, err := Load("", Overrides{})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Server.HTTPAddr != "127.0.0.1:28080" {
		t.Fatalf("qualified env key should win, got %q", cfg.Server.HTTPAddr)
	}
	if cfg.Logging.Format != "text" {
		t.Fatalf("Format = %q, want text", cfg.Logging.Format)
	}
}

func TestFlagOverridesBeatEnv(t *testing.T) {
	t.Setenv("CHRONICLE_SERVER_HTTP_ADDR", "127.0.0.1:28080")
	t.Setenv("CHRONICLE_LOGGING_LEVEL", "error")

	httpAddr := "127.0.0.1:38080"
	level := "debug"
	cfg, err := Load("", Overrides{HTTPAddr: &httpAddr, LogLevel: &level})
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Server.HTTPAddr != httpAddr {
		t.Fatalf("HTTPAddr = %q, want flag override", cfg.Server.HTTPAddr)
	}
	if cfg.Logging.Level != "debug" {
		t.Fatalf("Level = %q, want debug", cfg.Logging.Level)
	}
}

func TestInvalidEnvDuration(t *testing.T) {
	t.Setenv("CHRONICLE_SERVER_READ_TIMEOUT", "not-a-duration")
	_, err := Load("", Overrides{})
	if err == nil {
		t.Fatal("expected error for invalid duration env var")
	}
	if !strings.Contains(err.Error(), "CHRONICLE_SERVER_READ_TIMEOUT") {
		t.Fatalf("error %q should name the env var", err)
	}
}

func TestInvalidEnvInteger(t *testing.T) {
	t.Setenv("CHRONICLE_INGEST_MAX_BATCH_SIZE", "many")
	_, err := Load("", Overrides{})
	if err == nil {
		t.Fatal("expected error for invalid integer env var")
	}
	if !strings.Contains(err.Error(), "CHRONICLE_INGEST_MAX_BATCH_SIZE") {
		t.Fatalf("error %q should name the env var", err)
	}
}

func TestValidateErrors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{
			name:   "bad http addr",
			mutate: func(c *Config) { c.Server.HTTPAddr = "8080" },
			want:   "server.http_addr",
		},
		{
			name:   "same listen addrs",
			mutate: func(c *Config) { c.Server.GRPCAddr = c.Server.HTTPAddr },
			want:   "must be different",
		},
		{
			name:   "otlp grpc matches http",
			mutate: func(c *Config) { c.OTLP.GRPCAddr = c.Server.HTTPAddr },
			want:   "otlp.grpc_addr",
		},
		{
			name:   "zero otlp max recv",
			mutate: func(c *Config) { c.OTLP.MaxRecvMsgBytes = 0 },
			want:   "otlp.max_recv_msg_bytes",
		},
		{
			name:   "non-positive timeout",
			mutate: func(c *Config) { c.Server.IdleTimeout = 0 },
			want:   "server.idle_timeout",
		},
		{
			name:   "empty data dir",
			mutate: func(c *Config) { c.Storage.DataDir = "  " },
			want:   "storage.data_dir",
		},
		{
			name:   "bad wal mode",
			mutate: func(c *Config) { c.Storage.WALSyncMode = "sometimes" },
			want:   "storage.wal_sync_mode",
		},
		{
			name:   "zero memtable",
			mutate: func(c *Config) { c.Storage.MemtableSize = 0 },
			want:   "storage.memtable_size",
		},
		{
			name:   "zero retention",
			mutate: func(c *Config) { c.Storage.Retention = 0 },
			want:   "storage.retention",
		},
		{
			name:   "zero compaction min blocks",
			mutate: func(c *Config) { c.Storage.CompactionMinBlocks = 0 },
			want:   "storage.compaction_min_blocks",
		},
		{
			name:   "compaction max below min",
			mutate: func(c *Config) { c.Storage.CompactionMaxBlocks = 1 },
			want:   "storage.compaction_max_blocks",
		},
		{
			name:   "zero max body",
			mutate: func(c *Config) { c.Ingest.MaxBodyBytes = 0 },
			want:   "ingest.max_body_bytes",
		},
		{
			name:   "zero batch size",
			mutate: func(c *Config) { c.Ingest.MaxBatchSize = 0 },
			want:   "ingest.max_batch_size",
		},
		{
			name: "zero queue capacity",
			mutate: func(c *Config) {
				c.Ingest.QueueCapacity = 0
				c.Ingest.QueueDepth = 0
			},
			want: "ingest.queue_capacity",
		},
		{
			name:   "negative rate limit",
			mutate: func(c *Config) { c.Ingest.RateLimit = -1 },
			want:   "ingest.rate_limit",
		},
		{
			name:   "zero flush interval",
			mutate: func(c *Config) { c.Ingest.FlushInterval = 0 },
			want:   "ingest.flush_interval",
		},
		{
			name:   "bad log level",
			mutate: func(c *Config) { c.Logging.Level = "trace" },
			want:   "logging.level",
		},
		{
			name:   "bad log format",
			mutate: func(c *Config) { c.Logging.Format = "xml" },
			want:   "logging.format",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := Default()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatal("expected validation error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err, tc.want)
			}
		})
	}
}

func TestParseByteSize(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   string
		want ByteSize
	}{
		{in: "1024", want: 1024},
		{in: "64MiB", want: 64 << 20},
		{in: "64MB", want: 64_000_000},
		{in: "1GiB", want: 1 << 30},
		{in: "2K", want: 2048},
		{in: "1.5KiB", want: 1536},
	}
	for _, tc := range cases {
		got, err := ParseByteSize(tc.in)
		if err != nil {
			t.Fatalf("ParseByteSize(%q) unexpected error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("ParseByteSize(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}

	if _, err := ParseByteSize(""); err == nil {
		t.Fatal("expected error for empty size")
	}
	if _, err := ParseByteSize("-1"); err == nil {
		t.Fatal("expected error for negative size")
	}
	if _, err := ParseByteSize("abc"); err == nil {
		t.Fatal("expected error for invalid size")
	}
}

func TestLoadExampleConfig(t *testing.T) {
	path := filepath.Join("..", "..", "configs", "chronicle.example.yaml")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("example config missing: %v", err)
	}
	cfg, err := Load(path, Overrides{})
	if err != nil {
		t.Fatalf("example config should load: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("example config should be valid: %v", err)
	}
}

func TestLoadDeployConfig(t *testing.T) {
	path := filepath.Join("..", "..", "deploy", "chronicle.yaml")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("deploy config missing: %v", err)
	}
	cfg, err := Load(path, Overrides{})
	if err != nil {
		t.Fatalf("deploy config should load: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("deploy config should be valid: %v", err)
	}
	if cfg.Server.HTTPAddr != ":8080" {
		t.Fatalf("HTTPAddr = %q, want :8080", cfg.Server.HTTPAddr)
	}
	if cfg.OTLP.GRPCAddr != ":4317" || !cfg.OTLP.GRPCEnabled {
		t.Fatalf("OTLP = %+v, want :4317 enabled", cfg.OTLP)
	}
	if cfg.Storage.DataDir != "/var/lib/chronicle" {
		t.Fatalf("DataDir = %q, want /var/lib/chronicle", cfg.Storage.DataDir)
	}
}

func TestInvalidYAMLDuration(t *testing.T) {
	path := writeTempConfig(t, `
server:
  read_timeout: nope
`)
	_, err := Load(path, Overrides{})
	if err == nil {
		t.Fatal("expected error for invalid YAML duration")
	}
}

func writeTempConfig(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "chronicle.yaml")
	if err := os.WriteFile(path, []byte(contents), 0o644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	return path
}
