package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Load builds a Config from defaults, an optional YAML file, CHRONICLE_*
// environment variables, and CLI overrides. Later sources win.
func Load(path string, overrides Overrides) (Config, error) {
	cfg := Default()

	if strings.TrimSpace(path) != "" {
		if err := loadFile(&cfg, path); err != nil {
			return Config{}, err
		}
	}

	if err := applyEnv(&cfg); err != nil {
		return Config{}, err
	}

	applyOverrides(&cfg, overrides)
	normalize(&cfg)

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func normalize(cfg *Config) {
	cfg.Storage.WALSyncMode = strings.ToLower(strings.TrimSpace(cfg.Storage.WALSyncMode))
	cfg.Logging.Level = strings.ToLower(strings.TrimSpace(cfg.Logging.Level))
	cfg.Logging.Format = strings.ToLower(strings.TrimSpace(cfg.Logging.Format))
	cfg.Server.HTTPAddr = strings.TrimSpace(cfg.Server.HTTPAddr)
	cfg.Server.GRPCAddr = strings.TrimSpace(cfg.Server.GRPCAddr)
	cfg.OTLP.GRPCAddr = strings.TrimSpace(cfg.OTLP.GRPCAddr)
	cfg.Storage.DataDir = strings.TrimSpace(cfg.Storage.DataDir)

	if cfg.Ingest.QueueCapacity <= 0 && cfg.Ingest.QueueDepth > 0 {
		cfg.Ingest.QueueCapacity = cfg.Ingest.QueueDepth
	}
	if cfg.Ingest.QueueDepth <= 0 && cfg.Ingest.QueueCapacity > 0 {
		cfg.Ingest.QueueDepth = cfg.Ingest.QueueCapacity
	}
	if cfg.Ingest.QueueCapacity > 0 && cfg.Ingest.QueueDepth > 0 && cfg.Ingest.QueueCapacity != cfg.Ingest.QueueDepth {
		cfg.Ingest.QueueDepth = cfg.Ingest.QueueCapacity
	}
	if cfg.Ingest.RateLimitPerSec == 0 && cfg.Ingest.RateLimit > 0 {
		cfg.Ingest.RateLimitPerSec = cfg.Ingest.RateLimit
	}
	if cfg.Ingest.RateLimit == 0 && cfg.Ingest.RateLimitPerSec > 0 {
		cfg.Ingest.RateLimit = cfg.Ingest.RateLimitPerSec
	}
	if cfg.Ingest.RateLimitPerSec > 0 && cfg.Ingest.RateLimit > 0 && cfg.Ingest.RateLimitPerSec != cfg.Ingest.RateLimit {
		cfg.Ingest.RateLimit = cfg.Ingest.RateLimitPerSec
	}
	if cfg.Ingest.RateLimitPerSec > 0 && cfg.Ingest.RateLimitBurst <= 0 {
		cfg.Ingest.RateLimitBurst = cfg.Ingest.RateLimitPerSec
	}
}

func loadFile(cfg *Config, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config file %q: %w", path, err)
	}

	var raw rawConfig
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&raw); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return fmt.Errorf("parse config file %q: %w", path, err)
	}

	applyRaw(cfg, raw)
	return nil
}

func applyOverrides(cfg *Config, overrides Overrides) {
	if overrides.HTTPAddr != nil {
		cfg.Server.HTTPAddr = *overrides.HTTPAddr
	}
	if overrides.GRPCAddr != nil {
		cfg.Server.GRPCAddr = *overrides.GRPCAddr
	}
	if overrides.DataDir != nil {
		cfg.Storage.DataDir = *overrides.DataDir
	}
	if overrides.LogLevel != nil {
		cfg.Logging.Level = *overrides.LogLevel
	}
	if overrides.LogFormat != nil {
		cfg.Logging.Format = *overrides.LogFormat
	}
	if overrides.EnablePprof != nil {
		cfg.Server.EnablePprof = *overrides.EnablePprof
	}
}
