package trace

import (
	"context"
	"time"

	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
)

// Service loads traces and span windows from storage and assembles waterfalls
// and service graphs.
type Service struct {
	store *storage.Engine
}

// New returns a trace Service backed by store.
func New(store *storage.Engine) *Service {
	return &Service{store: store}
}

// GetTrace loads every span for id and returns the assembled waterfall.
func (s *Service) GetTrace(ctx context.Context, id model.TraceID) (*Waterfall, error) {
	if s == nil || s.store == nil {
		return nil, ErrNilService
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	spans, err := s.store.GetTrace(ctx, id)
	if err != nil {
		return nil, err
	}
	if len(spans) == 0 {
		return nil, ErrTraceNotFound
	}
	return BuildWaterfall(spans), nil
}

// GetServiceGraph scans spans whose start time falls in [start, end] and
// returns the inferred service dependency graph. A zero start or end leaves
// that bound open.
func (s *Service) GetServiceGraph(ctx context.Context, start, end time.Time) (*ServiceGraph, error) {
	spans, err := s.scanWindow(ctx, start, end)
	if err != nil {
		return nil, err
	}
	return BuildServiceGraph(spans), nil
}

// ListServices returns per-service health and latency summaries for spans
// whose start time falls in [start, end].
func (s *Service) ListServices(ctx context.Context, start, end time.Time) ([]ServiceNode, error) {
	graph, err := s.GetServiceGraph(ctx, start, end)
	if err != nil {
		return nil, err
	}
	return graph.Nodes, nil
}

func (s *Service) scanWindow(ctx context.Context, start, end time.Time) ([]model.Span, error) {
	if s == nil || s.store == nil {
		return nil, ErrNilService
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	startNano, endNano, err := windowBounds(start, end)
	if err != nil {
		return nil, err
	}
	return s.store.QuerySpans(ctx, storage.SpanQuery{Start: startNano, End: endNano})
}

func windowBounds(start, end time.Time) (int64, int64, error) {
	startNano := nanoBound(start)
	endNano := nanoBound(end)
	if startNano > 0 && endNano > 0 && endNano < startNano {
		return 0, 0, ErrInvalidTimeRange
	}
	return startNano, endNano, nil
}

func nanoBound(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}
