package app

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/suhr25/chronicle/internal/config"
	"github.com/suhr25/chronicle/internal/otlp"
)

// OTLP is a lifecycle-managed OpenTelemetry receiver bound to ingest and HTTP.
type OTLP struct {
	cfg    config.OTLPConfig
	ingest *Ingest
	http   *HTTPServer
	log    *slog.Logger

	mu   sync.Mutex
	grpc *otlp.GRPCServer
}

// NewOTLP constructs an OTLP component. Ingest must start first so the
// pipeline is available, and HTTP should start after routes are mounted.
func NewOTLP(cfg config.OTLPConfig, ingest *Ingest, httpServer *HTTPServer, logger *slog.Logger) *OTLP {
	if logger == nil {
		logger = slog.Default()
	}
	return &OTLP{
		cfg:    cfg,
		ingest: ingest,
		http:   httpServer,
		log:    logger,
	}
}

// Name implements Component.
func (o *OTLP) Name() string { return "otlp" }

// GRPCAddr returns the bound OTLP gRPC address after Start, or empty when disabled.
func (o *OTLP) GRPCAddr() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.grpc == nil {
		return ""
	}
	return o.grpc.Addr()
}

// Start implements Component.
func (o *OTLP) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.ingest == nil {
		return fmt.Errorf("otlp requires ingest")
	}
	pipeline := o.ingest.Ingester()
	if pipeline == nil {
		return fmt.Errorf("ingest pipeline is not started")
	}

	if o.http != nil {
		otlp.NewReceiver(pipeline).Register(o.http.Mux())
	}

	if !o.cfg.GRPCEnabled {
		o.log.Info("otlp grpc receiver disabled")
		return nil
	}

	server := otlp.NewGRPCServer(otlp.GRPCConfig{
		Addr:            o.cfg.GRPCAddr,
		MaxRecvMsgBytes: int(o.cfg.MaxRecvMsgBytes),
	}, pipeline, o.log)
	if err := server.Start(); err != nil {
		return err
	}

	o.mu.Lock()
	o.grpc = server
	o.mu.Unlock()

	o.log.Info("otlp receiver started",
		"grpc_addr", server.Addr(),
		"max_recv_msg_bytes", o.cfg.MaxRecvMsgBytes,
	)
	return nil
}

// Stop implements Component. The gRPC server is drained before ingest closes.
func (o *OTLP) Stop(ctx context.Context) error {
	o.mu.Lock()
	server := o.grpc
	o.grpc = nil
	o.mu.Unlock()
	if server == nil {
		return nil
	}
	if err := server.Stop(ctx); err != nil {
		return fmt.Errorf("stop otlp grpc: %w", err)
	}
	return nil
}
