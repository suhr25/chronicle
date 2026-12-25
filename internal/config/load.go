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
	cfg.Storage.DataDir = strings.TrimSpace(cfg.Storage.DataDir)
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

	// Apply ingest integers, including explicit zeros, by re-decoding into a map
	// so omitted keys keep defaults while present keys override.
	if err := applyIngestFromYAML(cfg, data); err != nil {
		return fmt.Errorf("parse config file %q: %w", path, err)
	}
	return nil
}

func applyIngestFromYAML(cfg *Config, data []byte) error {
	var root map[string]any
	if err := yaml.Unmarshal(data, &root); err != nil {
		return err
	}
	ingest, ok := root["ingest"]
	if !ok || ingest == nil {
		return nil
	}
	block, ok := ingest.(map[string]any)
	if !ok {
		return fmt.Errorf("ingest must be a mapping")
	}
	if v, exists := block["max_batch_size"]; exists {
		n, err := asInt(v, "ingest.max_batch_size")
		if err != nil {
			return err
		}
		cfg.Ingest.MaxBatchSize = n
	}
	if v, exists := block["queue_depth"]; exists {
		n, err := asInt(v, "ingest.queue_depth")
		if err != nil {
			return err
		}
		cfg.Ingest.QueueDepth = n
	}
	if v, exists := block["rate_limit"]; exists {
		n, err := asInt(v, "ingest.rate_limit")
		if err != nil {
			return err
		}
		cfg.Ingest.RateLimit = n
	}
	return nil
}

func asInt(v any, field string) (int, error) {
	switch n := v.(type) {
	case int:
		return n, nil
	case int64:
		return int(n), nil
	case uint64:
		return int(n), nil
	case float64:
		if n != float64(int(n)) {
			return 0, fmt.Errorf("%s must be an integer", field)
		}
		return int(n), nil
	default:
		return 0, fmt.Errorf("%s must be an integer", field)
	}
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
}
