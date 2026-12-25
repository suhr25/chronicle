package app

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"

	"github.com/suhr25/chronicle/internal/api"
	"github.com/suhr25/chronicle/internal/config"
)

// HTTPServer is a lifecycle-managed HTTP listener. Health endpoints are always
// registered; ingest and query handlers attach to the same mux.
type HTTPServer struct {
	cfg    config.ServerConfig
	log    *slog.Logger
	mux    *http.ServeMux
	server *http.Server

	mu       sync.Mutex
	listener net.Listener
	addr     string
	cancel   context.CancelFunc
}

// NewHTTPServer constructs an HTTP component bound to the configured address.
func NewHTTPServer(cfg config.ServerConfig, logger *slog.Logger) *HTTPServer {
	if logger == nil {
		logger = slog.Default()
	}
	mux := http.NewServeMux()
	s := &HTTPServer{
		cfg: cfg,
		log: logger,
		mux: mux,
	}
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/readyz", s.handleHealth)
	return s
}

// Name implements Component.
func (s *HTTPServer) Name() string { return "http" }

// Addr returns the bound listen address after Start.
func (s *HTTPServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

// Handler returns the HTTP handler, useful for tests.
func (s *HTTPServer) Handler() http.Handler { return api.Wrap(s.mux) }

// Mux returns the server mux so other components can register routes.
func (s *HTTPServer) Mux() *http.ServeMux { return s.mux }

// Start implements Component.
func (s *HTTPServer) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ln, err := net.Listen("tcp", s.cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen http %s: %w", s.cfg.HTTPAddr, err)
	}

	baseCtx, cancel := context.WithCancel(ctx)

	s.mu.Lock()
	s.listener = ln
	s.addr = ln.Addr().String()
	s.cancel = cancel
	s.server = &http.Server{
		Handler:      s.Handler(),
		ReadTimeout:  s.cfg.ReadTimeout,
		WriteTimeout: s.cfg.WriteTimeout,
		IdleTimeout:  s.cfg.IdleTimeout,
		BaseContext:  func(net.Listener) context.Context { return baseCtx },
	}
	srv := s.server
	s.mu.Unlock()

	s.log.Info("http server listening", "addr", s.Addr())

	go func() {
		if serveErr := srv.Serve(ln); serveErr != nil && serveErr != http.ErrServerClosed {
			s.log.Error("http server stopped unexpectedly", "error", serveErr)
		}
	}()
	return nil
}

// Stop implements Component.
func (s *HTTPServer) Stop(ctx context.Context) error {
	s.mu.Lock()
	srv := s.server
	cancel := s.cancel
	s.cancel = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if srv == nil {
		return nil
	}
	if err := srv.Shutdown(ctx); err != nil {
		return fmt.Errorf("shutdown http server: %w", err)
	}
	return nil
}

func (s *HTTPServer) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}
