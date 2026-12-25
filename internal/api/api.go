package api

import (
	"net/http"
	"time"

	"github.com/suhr25/chronicle/internal/ingest"
	"github.com/suhr25/chronicle/internal/query"
	"github.com/suhr25/chronicle/internal/storage"
	"github.com/suhr25/chronicle/internal/trace"
)

const (
	defaultPageLimit = 100
	maxPageLimit     = 1000
	defaultLookback  = time.Hour
	defaultTimeout   = 30 * time.Second
	maxQueryBytes    = 1 << 20
)

// Server serves query, trace, service, and stats HTTP endpoints.
type Server struct {
	store   *storage.Engine
	query   *query.Engine
	traces  *trace.Service
	ingest  *ingest.Ingester
	timeout time.Duration
	now     func() time.Time
}

// Options configures optional Server dependencies.
type Options struct {
	Query   *query.Engine
	Traces  *trace.Service
	Ingest  *ingest.Ingester
	Timeout time.Duration
	Now     func() time.Time
}

// New constructs an API server backed by store.
// Missing query and trace engines are created from store.
func New(store *storage.Engine, opts Options) *Server {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	qe := opts.Query
	if qe == nil && store != nil {
		qe = query.New(store, query.Options{DefaultLimit: query.MaxResultLimit})
	}
	traces := opts.Traces
	if traces == nil && store != nil {
		traces = trace.New(store)
	}
	return &Server{
		store:   store,
		query:   qe,
		traces:  traces,
		ingest:  opts.Ingest,
		timeout: timeout,
		now:     now,
	}
}

// Handler returns an HTTP handler with query routes, CORS, and timeouts.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.Register(mux)
	return Wrap(mux)
}

// Register mounts API routes on mux.
func (s *Server) Register(mux *http.ServeMux) {
	if mux == nil {
		return
	}
	mux.Handle("GET /v1/query", s.withTimeout(http.HandlerFunc(s.handleQuery)))
	mux.Handle("POST /v1/query", s.withTimeout(http.HandlerFunc(s.handleQuery)))
	mux.Handle("GET /v1/traces/{trace_id}", s.withTimeout(http.HandlerFunc(s.handleTrace)))
	mux.Handle("GET /v1/services/graph", s.withTimeout(http.HandlerFunc(s.handleServiceGraph)))
	mux.Handle("GET /v1/services", s.withTimeout(http.HandlerFunc(s.handleServices)))
	mux.Handle("GET /v1/stats", s.withTimeout(http.HandlerFunc(s.handleStats)))
}

// Wrap applies CORS headers and OPTIONS preflight handling to next.
func Wrap(next http.Handler) http.Handler {
	if next == nil {
		next = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeCORS(w, r)
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withTimeout(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timeout := defaultTimeout
		if s != nil && s.timeout > 0 {
			timeout = s.timeout
		}
		ctx := r.Context()
		var cancel func()
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			ctx, cancel = contextWithTimeout(ctx, timeout)
			defer cancel()
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
