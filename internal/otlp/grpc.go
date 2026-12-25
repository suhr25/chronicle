package otlp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	// Register gzip so OTLP gRPC clients can compress Export payloads.
	_ "google.golang.org/grpc/encoding/gzip"

	"github.com/suhr25/chronicle/internal/ingest"
	"github.com/suhr25/chronicle/internal/model"
)

const defaultMaxRecvMsgBytes = 4 << 20

// GRPCConfig controls the OTLP gRPC listener.
type GRPCConfig struct {
	// Addr is the listen address. Empty selects ":4317".
	Addr string
	// MaxRecvMsgBytes is the maximum inbound message size. Zero selects 4MiB.
	MaxRecvMsgBytes int
}

// GRPCServer serves OTLP LogsService and TraceService Export RPCs.
type GRPCServer struct {
	cfg    GRPCConfig
	ingest *ingest.Ingester
	log    *slog.Logger

	logs   *logsService
	traces *traceService

	mu       sync.Mutex
	server   *grpc.Server
	listener net.Listener
	addr     string
}

// NewGRPCServer constructs an OTLP gRPC server bound to ingest.
func NewGRPCServer(cfg GRPCConfig, ing *ingest.Ingester, logger *slog.Logger) *GRPCServer {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.Addr == "" {
		cfg.Addr = ":4317"
	}
	if cfg.MaxRecvMsgBytes <= 0 {
		cfg.MaxRecvMsgBytes = defaultMaxRecvMsgBytes
	}
	return &GRPCServer{
		cfg:    cfg,
		ingest: ing,
		log:    logger,
		logs:   &logsService{ingest: ing},
		traces: &traceService{ingest: ing},
	}
}

// Addr returns the bound listen address after Start.
func (s *GRPCServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

// Start listens on the configured address and serves OTLP RPCs.
func (s *GRPCServer) Start() error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen otlp grpc %s: %w", s.cfg.Addr, err)
	}

	srv := grpc.NewServer(grpc.MaxRecvMsgSize(s.cfg.MaxRecvMsgBytes))
	collogspb.RegisterLogsServiceServer(srv, s.logs)
	coltracepb.RegisterTraceServiceServer(srv, s.traces)

	s.mu.Lock()
	s.listener = ln
	s.server = srv
	s.addr = ln.Addr().String()
	s.mu.Unlock()

	s.log.Info("otlp grpc server listening", "addr", s.Addr())

	go func() {
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			s.log.Error("otlp grpc server stopped unexpectedly", "error", serveErr)
		}
	}()
	return nil
}

// Stop gracefully drains in-flight RPCs, then forces remaining connections closed
// if ctx expires.
func (s *GRPCServer) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	srv := s.server
	s.server = nil
	s.listener = nil
	s.mu.Unlock()
	if srv == nil {
		return nil
	}

	done := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		srv.Stop()
		<-done
		return ctx.Err()
	}
}

type logsService struct {
	collogspb.UnimplementedLogsServiceServer
	ingest *ingest.Ingester
}

func (s *logsService) Export(ctx context.Context, req *collogspb.ExportLogsServiceRequest) (*collogspb.ExportLogsServiceResponse, error) {
	if s.ingest == nil {
		return nil, status.Error(codes.Unavailable, "otlp receiver is not ready")
	}
	entries, err := ConvertLogs(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if len(entries) == 0 {
		return &collogspb.ExportLogsServiceResponse{}, nil
	}
	if err := s.ingest.SubmitLogs(ctx, entries, int64(estimateLogBytes(entries))); err != nil {
		return nil, mapSubmitError(err)
	}
	return &collogspb.ExportLogsServiceResponse{}, nil
}

type traceService struct {
	coltracepb.UnimplementedTraceServiceServer
	ingest *ingest.Ingester
}

func (s *traceService) Export(ctx context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	if s.ingest == nil {
		return nil, status.Error(codes.Unavailable, "otlp receiver is not ready")
	}
	spans, err := ConvertTraces(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if len(spans) == 0 {
		return &coltracepb.ExportTraceServiceResponse{}, nil
	}
	if err := s.ingest.SubmitSpans(ctx, spans, int64(estimateSpanBytes(spans))); err != nil {
		return nil, mapSubmitError(err)
	}
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

func mapSubmitError(err error) error {
	switch {
	case errors.Is(err, ingest.ErrClosed):
		return status.Error(codes.Unavailable, "ingest is shutting down")
	case errors.Is(err, ingest.ErrRateLimited), errors.Is(err, ingest.ErrBackpressure):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, ingest.ErrInvalidPayload):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return status.Error(codes.Internal, "failed to persist batch")
	}
}

func estimateLogBytes(entries []model.LogEntry) int {
	n := 0
	for i := range entries {
		n += len(entries[i].Body) + len(entries[i].Service) + 64
	}
	if n == 0 {
		return 1
	}
	return n
}

func estimateSpanBytes(spans []model.Span) int {
	n := 0
	for i := range spans {
		n += len(spans[i].Name) + len(spans[i].Service) + 64
	}
	if n == 0 {
		return 1
	}
	return n
}
