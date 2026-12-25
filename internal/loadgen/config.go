package loadgen

import (
	"fmt"
	"strings"
	"time"
)

const (
	defaultTargetHTTP = "http://localhost:8080"
	defaultTargetGRPC = "localhost:4317"
	defaultWorkers    = 4
	defaultBatchSize  = 8
	defaultErrorRate  = 0.02
	defaultEnv        = "prod"
	maxExportRecords  = 1000
)

// Protocol selects the export transport used by a Runner.
type Protocol string

// Supported export protocols.
const (
	ProtocolHTTP     Protocol = "http"
	ProtocolOTLPHTTP Protocol = "otlp-http"
	ProtocolOTLPGRPC Protocol = "otlp-grpc"
)

// ParseProtocol converts a protocol name to a Protocol.
func ParseProtocol(s string) (Protocol, error) {
	switch Protocol(strings.ToLower(strings.TrimSpace(s))) {
	case ProtocolHTTP:
		return ProtocolHTTP, nil
	case ProtocolOTLPHTTP:
		return ProtocolOTLPHTTP, nil
	case ProtocolOTLPGRPC:
		return ProtocolOTLPGRPC, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidProtocol, s)
	}
}

// Valid reports whether p is a supported protocol.
func (p Protocol) Valid() bool {
	switch p {
	case ProtocolHTTP, ProtocolOTLPHTTP, ProtocolOTLPGRPC:
		return true
	default:
		return false
	}
}

// String returns the canonical protocol name.
func (p Protocol) String() string {
	if p == "" {
		return string(ProtocolHTTP)
	}
	return string(p)
}

// Config controls generation, pacing, and export targets.
type Config struct {
	// Protocol is http, otlp-http, or otlp-grpc. Empty selects http.
	Protocol Protocol
	// TargetHTTP is the Chronicle HTTP base URL. Empty selects
	// http://localhost:8080.
	TargetHTTP string
	// TargetGRPC is the OTLP gRPC dial address. Empty selects localhost:4317.
	TargetGRPC string
	// Rate is the target traces per second across all workers. Zero sends
	// as fast as the target accepts batches.
	Rate float64
	// Workers is the concurrent export worker count. Zero selects 4.
	Workers int
	// Duration is how long Run generates traffic. Zero runs until the
	// context is canceled.
	Duration time.Duration
	// BatchSize is the number of traces packed into each export batch.
	// Zero selects 8.
	BatchSize int
	// ErrorRate is the fraction of traces that fail and the chance of a
	// slow-tail latency spike. Zero disables injected errors.
	ErrorRate float64
	// Seed enables deterministic generation when non-zero.
	Seed int64
	// Gzip compresses HTTP JSON and OTLP/HTTP request bodies.
	Gzip bool
	// Env is written onto generated labels. Empty selects prod.
	Env string
	// Now supplies timestamps. Nil uses time.Now.
	Now func() time.Time
}

// Default returns a Config populated with production-safe defaults.
func Default() Config {
	return Config{
		Protocol:   ProtocolHTTP,
		TargetHTTP: defaultTargetHTTP,
		TargetGRPC: defaultTargetGRPC,
		Workers:    defaultWorkers,
		BatchSize:  defaultBatchSize,
		ErrorRate:  defaultErrorRate,
		Env:        defaultEnv,
	}
}

func (c Config) withDefaults() (Config, error) {
	if c.Protocol == "" {
		c.Protocol = ProtocolHTTP
	}
	parsed, err := ParseProtocol(string(c.Protocol))
	if err != nil {
		return Config{}, err
	}
	c.Protocol = parsed

	c.TargetHTTP = strings.TrimSpace(c.TargetHTTP)
	if c.TargetHTTP == "" {
		c.TargetHTTP = defaultTargetHTTP
	}
	if !strings.Contains(c.TargetHTTP, "://") {
		c.TargetHTTP = "http://" + c.TargetHTTP
	}
	c.TargetHTTP = strings.TrimRight(c.TargetHTTP, "/")

	c.TargetGRPC = strings.TrimSpace(c.TargetGRPC)
	if c.TargetGRPC == "" {
		c.TargetGRPC = defaultTargetGRPC
	}

	if c.Rate < 0 {
		return Config{}, fmt.Errorf("%w: rate must be greater than or equal to 0", ErrInvalidConfig)
	}
	if c.Workers < 0 {
		return Config{}, fmt.Errorf("%w: workers must be greater than 0", ErrInvalidConfig)
	}
	if c.Workers == 0 {
		c.Workers = defaultWorkers
	}
	if c.Duration < 0 {
		return Config{}, fmt.Errorf("%w: duration must be greater than or equal to 0", ErrInvalidConfig)
	}
	if c.BatchSize < 0 {
		return Config{}, fmt.Errorf("%w: batch size must be greater than 0", ErrInvalidConfig)
	}
	if c.BatchSize == 0 {
		c.BatchSize = defaultBatchSize
	}
	if c.ErrorRate < 0 || c.ErrorRate > 1 {
		return Config{}, fmt.Errorf("%w: error rate must be between 0 and 1", ErrInvalidConfig)
	}
	c.Env = strings.TrimSpace(c.Env)
	if c.Env == "" {
		c.Env = defaultEnv
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c, nil
}
