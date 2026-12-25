package trace

import (
	"math"
	"sort"

	"github.com/suhr25/chronicle/internal/model"
)

// ServiceNode is the health and latency summary for one service.
type ServiceNode struct {
	Service      string
	RequestCount int
	ErrorCount   int
	ErrorRate    float64
	AvgDuration  float64
	P50          float64
	P95          float64
	P99          float64
}

// ServiceEdge is a directed caller-to-callee dependency.
type ServiceEdge struct {
	Source      string
	Target      string
	CallCount   int
	ErrorCount  int
	ErrorRate   float64
	AvgDuration float64
	P50         float64
	P95         float64
	P99         float64
}

// ServiceGraph is a deterministic service dependency graph.
type ServiceGraph struct {
	Nodes []ServiceNode
	Edges []ServiceEdge
}

type spanKey struct {
	trace model.TraceID
	span  model.SpanID
}

type latencyBucket struct {
	durations []float64
	errors    int
}

// BuildServiceGraph infers a service dependency graph from parent-child spans.
// Cross-service relationships become caller-to-callee edges. Same-service
// parent-child calls are recorded as self-loop edges. An empty input returns a
// non-nil graph with empty node and edge lists.
func BuildServiceGraph(spans []model.Span) *ServiceGraph {
	graph := &ServiceGraph{
		Nodes: []ServiceNode{},
		Edges: []ServiceEdge{},
	}
	if len(spans) == 0 {
		return graph
	}

	byID := make(map[spanKey]model.Span, len(spans))
	for i := range spans {
		span := spans[i]
		if span.SpanID.IsZero() {
			continue
		}
		key := spanKey{trace: span.TraceID, span: span.SpanID}
		if _, exists := byID[key]; exists {
			continue
		}
		byID[key] = span
	}

	nodes := make(map[string]*latencyBucket)
	edges := make(map[[2]string]*latencyBucket)
	for _, span := range byID {
		if span.Service == "" {
			continue
		}
		bucket := nodes[span.Service]
		if bucket == nil {
			bucket = &latencyBucket{}
			nodes[span.Service] = bucket
		}
		bucket.durations = append(bucket.durations, float64(nonNegative(span.DurationNanos())))
		if span.StatusCode == model.SpanStatusError {
			bucket.errors++
		}

		if span.ParentSpanID.IsZero() {
			continue
		}
		parent, ok := byID[spanKey{trace: span.TraceID, span: span.ParentSpanID}]
		if !ok || parent.Service == "" {
			continue
		}
		edgeKey := [2]string{parent.Service, span.Service}
		edge := edges[edgeKey]
		if edge == nil {
			edge = &latencyBucket{}
			edges[edgeKey] = edge
		}
		edge.durations = append(edge.durations, float64(nonNegative(span.DurationNanos())))
		if span.StatusCode == model.SpanStatusError {
			edge.errors++
		}
	}

	graph.Nodes = make([]ServiceNode, 0, len(nodes))
	for service, bucket := range nodes {
		graph.Nodes = append(graph.Nodes, summarizeNode(service, bucket))
	}
	sort.Slice(graph.Nodes, func(i, j int) bool {
		return graph.Nodes[i].Service < graph.Nodes[j].Service
	})

	graph.Edges = make([]ServiceEdge, 0, len(edges))
	for key, bucket := range edges {
		graph.Edges = append(graph.Edges, summarizeEdge(key[0], key[1], bucket))
	}
	sort.Slice(graph.Edges, func(i, j int) bool {
		if graph.Edges[i].Source != graph.Edges[j].Source {
			return graph.Edges[i].Source < graph.Edges[j].Source
		}
		return graph.Edges[i].Target < graph.Edges[j].Target
	})
	return graph
}

func summarizeNode(service string, bucket *latencyBucket) ServiceNode {
	stats := summarizeLatency(bucket)
	return ServiceNode{
		Service:      service,
		RequestCount: stats.count,
		ErrorCount:   stats.errors,
		ErrorRate:    stats.errorRate,
		AvgDuration:  stats.avg,
		P50:          stats.p50,
		P95:          stats.p95,
		P99:          stats.p99,
	}
}

func summarizeEdge(source, target string, bucket *latencyBucket) ServiceEdge {
	stats := summarizeLatency(bucket)
	return ServiceEdge{
		Source:      source,
		Target:      target,
		CallCount:   stats.count,
		ErrorCount:  stats.errors,
		ErrorRate:   stats.errorRate,
		AvgDuration: stats.avg,
		P50:         stats.p50,
		P95:         stats.p95,
		P99:         stats.p99,
	}
}

type latencyStats struct {
	count     int
	errors    int
	errorRate float64
	avg       float64
	p50       float64
	p95       float64
	p99       float64
}

func summarizeLatency(bucket *latencyBucket) latencyStats {
	stats := latencyStats{
		count:  len(bucket.durations),
		errors: bucket.errors,
	}
	if stats.count == 0 {
		return stats
	}
	stats.errorRate = float64(stats.errors) / float64(stats.count)
	var sum float64
	for _, duration := range bucket.durations {
		sum += duration
	}
	stats.avg = sum / float64(stats.count)
	stats.p50 = percentile(bucket.durations, 50)
	stats.p95 = percentile(bucket.durations, 95)
	stats.p99 = percentile(bucket.durations, 99)
	return stats
}

func percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}
