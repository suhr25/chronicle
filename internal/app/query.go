package app

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/suhr25/chronicle/internal/api"
	"github.com/suhr25/chronicle/internal/query"
	"github.com/suhr25/chronicle/internal/trace"
)

// Query is a lifecycle-managed query HTTP API bound to storage, ingest, and HTTP.
type Query struct {
	store  *Storage
	ingest *Ingest
	http   *HTTPServer
	log    *slog.Logger

	mu     sync.Mutex
	server *api.Server
}

// NewQuery constructs a query component. Storage and ingest must start first so
// engines are available, and HTTP should start after routes are mounted.
func NewQuery(store *Storage, ingest *Ingest, httpServer *HTTPServer, logger *slog.Logger) *Query {
	if logger == nil {
		logger = slog.Default()
	}
	return &Query{
		store:  store,
		ingest: ingest,
		http:   httpServer,
		log:    logger,
	}
}

// Name implements Component.
func (q *Query) Name() string { return "query" }

// Server returns the running API server, or nil before Start.
func (q *Query) Server() *api.Server {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.server
}

// Start implements Component.
func (q *Query) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if q.store == nil {
		return fmt.Errorf("query requires storage")
	}
	eng := q.store.Engine()
	if eng == nil {
		return fmt.Errorf("storage engine is not open")
	}

	opts := api.Options{
		Query:  query.New(eng, query.Options{DefaultLimit: query.MaxResultLimit}),
		Traces: trace.New(eng),
	}
	if q.ingest != nil {
		opts.Ingest = q.ingest.Ingester()
	}

	server := api.New(eng, opts)
	if q.http != nil {
		server.Register(q.http.Mux())
	}

	q.mu.Lock()
	q.server = server
	q.mu.Unlock()

	q.log.Info("query api started")
	return nil
}

// Stop implements Component.
func (q *Query) Stop(context.Context) error {
	q.mu.Lock()
	q.server = nil
	q.mu.Unlock()
	return nil
}
