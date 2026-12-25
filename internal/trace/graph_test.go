package trace

import (
	"math"
	"reflect"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func TestBuildServiceGraphEmpty(t *testing.T) {
	t.Parallel()

	graph := BuildServiceGraph(nil)
	if graph == nil || len(graph.Nodes) != 0 || len(graph.Edges) != 0 {
		t.Fatalf("empty graph = %+v", graph)
	}
}

func TestBuildServiceGraphEdgesAndSelfLoops(t *testing.T) {
	t.Parallel()

	spans := []model.Span{
		spanAt(1, 1, 0, "gateway", "POST /checkout", 0, 100, model.SpanStatusOk),
		spanAt(1, 2, 1, "checkout", "place-order", 10, 90, model.SpanStatusOk),
		spanAt(1, 3, 2, "checkout", "validate", 15, 25, model.SpanStatusOk),
		spanAt(1, 4, 2, "payments", "charge", 30, 70, model.SpanStatusError),
		spanAt(1, 5, 2, "inventory", "reserve", 40, 60, model.SpanStatusOk),
	}
	graph := BuildServiceGraph(spans)
	wantNodes := []string{"checkout", "gateway", "inventory", "payments"}
	gotNodes := make([]string, len(graph.Nodes))
	for i, node := range graph.Nodes {
		gotNodes[i] = node.Service
	}
	if !reflect.DeepEqual(gotNodes, wantNodes) {
		t.Fatalf("nodes = %v, want %v", gotNodes, wantNodes)
	}

	wantEdges := [][2]string{
		{"checkout", "checkout"},
		{"checkout", "inventory"},
		{"checkout", "payments"},
		{"gateway", "checkout"},
	}
	if len(graph.Edges) != len(wantEdges) {
		t.Fatalf("edges = %+v", graph.Edges)
	}
	for i, edge := range graph.Edges {
		if edge.Source != wantEdges[i][0] || edge.Target != wantEdges[i][1] {
			t.Fatalf("edge %d = %s -> %s, want %s -> %s", i, edge.Source, edge.Target, wantEdges[i][0], wantEdges[i][1])
		}
	}

	payments := findEdge(t, graph, "checkout", "payments")
	if payments.CallCount != 1 || payments.ErrorCount != 1 || payments.ErrorRate != 1 {
		t.Fatalf("payments edge = %+v", payments)
	}
	checkout := findNode(t, graph, "checkout")
	if checkout.RequestCount != 2 || checkout.ErrorCount != 0 {
		t.Fatalf("checkout node = %+v", checkout)
	}
}

func TestBuildServiceGraphPercentilesAndErrorRates(t *testing.T) {
	t.Parallel()

	spans := make([]model.Span, 0, 101)
	spans = append(spans, spanAt(1, 1, 0, "gateway", "root", 0, 1_000, model.SpanStatusOk))
	for i := 1; i <= 100; i++ {
		status := model.SpanStatusOk
		if i > 90 {
			status = model.SpanStatusError
		}
		spans = append(spans, spanAt(1, i+1, 1, "db", "query", int64(i), int64(i)+int64(i), status))
	}
	graph := BuildServiceGraph(spans)
	db := findNode(t, graph, "db")
	if db.RequestCount != 100 || db.ErrorCount != 10 {
		t.Fatalf("db counts = %+v", db)
	}
	if math.Abs(db.ErrorRate-0.10) > 1e-9 {
		t.Fatalf("db error rate = %v", db.ErrorRate)
	}
	if db.P50 != 50 || db.P95 != 95 || db.P99 != 99 {
		t.Fatalf("db percentiles p50=%v p95=%v p99=%v", db.P50, db.P95, db.P99)
	}
	if db.AvgDuration != 50.5 {
		t.Fatalf("db avg = %v, want 50.5", db.AvgDuration)
	}

	edge := findEdge(t, graph, "gateway", "db")
	if edge.CallCount != 100 || edge.ErrorCount != 10 {
		t.Fatalf("edge counts = %+v", edge)
	}
	if edge.P50 != 50 || edge.P95 != 95 || edge.P99 != 99 {
		t.Fatalf("edge percentiles p50=%v p95=%v p99=%v", edge.P50, edge.P95, edge.P99)
	}
}

func TestBuildServiceGraphDeterministic(t *testing.T) {
	t.Parallel()

	spans := []model.Span{
		spanAt(2, 2, 1, "zeta", "z", 5, 8, model.SpanStatusOk),
		spanAt(2, 1, 0, "alpha", "a", 0, 10, model.SpanStatusOk),
		spanAt(1, 2, 1, "mu", "m", 5, 9, model.SpanStatusOk),
		spanAt(1, 1, 0, "beta", "b", 0, 12, model.SpanStatusOk),
	}
	first := BuildServiceGraph(spans)
	second := BuildServiceGraph([]model.Span{spans[3], spans[1], spans[2], spans[0]})
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("graphs differ:\n%+v\n%+v", first, second)
	}
}

func findNode(t *testing.T, graph *ServiceGraph, service string) ServiceNode {
	t.Helper()
	for _, node := range graph.Nodes {
		if node.Service == service {
			return node
		}
	}
	t.Fatalf("missing node %s in %+v", service, graph.Nodes)
	return ServiceNode{}
}

func findEdge(t *testing.T, graph *ServiceGraph, source, target string) ServiceEdge {
	t.Helper()
	for _, edge := range graph.Edges {
		if edge.Source == source && edge.Target == target {
			return edge
		}
	}
	t.Fatalf("missing edge %s -> %s in %+v", source, target, graph.Edges)
	return ServiceEdge{}
}
