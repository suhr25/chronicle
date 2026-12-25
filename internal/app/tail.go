package app

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/suhr25/chronicle/internal/tail"
)

// Tail is a lifecycle-managed live-tail broker bound to ingest and HTTP.
type Tail struct {
	ingest *Ingest
	http   *HTTPServer
	log    *slog.Logger

	mu     sync.Mutex
	broker *tail.Broker
	server *tail.Server
}

// NewTail constructs a live-tail component. Ingest must start first so the
// pipeline is available, and HTTP should start after routes are mounted.
func NewTail(ingest *Ingest, httpServer *HTTPServer, logger *slog.Logger) *Tail {
	if logger == nil {
		logger = slog.Default()
	}
	return &Tail{
		ingest: ingest,
		http:   httpServer,
		log:    logger,
	}
}

// Name implements Component.
func (t *Tail) Name() string { return "tail" }

// Broker returns the running fan-out hub, or nil before Start.
func (t *Tail) Broker() *tail.Broker {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.broker
}

// Start implements Component.
func (t *Tail) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if t.ingest == nil {
		return fmt.Errorf("tail requires ingest")
	}
	pipeline := t.ingest.Ingester()
	if pipeline == nil {
		return fmt.Errorf("ingest pipeline is not started")
	}

	broker := tail.NewBroker(tail.Options{})
	pipeline.SetListener(broker)
	server := tail.NewServer(broker, tail.ServerOptions{})
	if t.http != nil {
		server.Register(t.http.Mux())
	}

	t.mu.Lock()
	t.broker = broker
	t.server = server
	t.mu.Unlock()

	t.log.Info("live tail started")
	return nil
}

// Stop implements Component. Closing the broker unblocks streaming handlers.
func (t *Tail) Stop(context.Context) error {
	t.mu.Lock()
	broker := t.broker
	t.broker = nil
	t.server = nil
	t.mu.Unlock()

	if t.ingest != nil {
		if pipeline := t.ingest.Ingester(); pipeline != nil {
			pipeline.SetListener(nil)
		}
	}
	if broker != nil {
		broker.Close()
	}
	return nil
}
