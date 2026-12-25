package api

import (
	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/query"
	"github.com/suhr25/chronicle/internal/trace"
)

type logJSON struct {
	Timestamp         string            `json:"timestamp"`
	ObservedTimestamp string            `json:"observed_timestamp,omitempty"`
	Severity          string            `json:"severity"`
	Service           string            `json:"service"`
	Body              string            `json:"body"`
	TraceID           string            `json:"trace_id,omitempty"`
	SpanID            string            `json:"span_id,omitempty"`
	Labels            map[string]string `json:"labels"`
	Attributes        map[string]string `json:"attributes,omitempty"`
}

type spanJSON struct {
	TraceID       string            `json:"trace_id"`
	SpanID        string            `json:"span_id"`
	ParentSpanID  string            `json:"parent_span_id,omitempty"`
	Name          string            `json:"name"`
	Service       string            `json:"service"`
	Kind          string            `json:"kind"`
	StartTime     string            `json:"start_time"`
	EndTime       string            `json:"end_time"`
	DurationMS    float64           `json:"duration_ms"`
	Status        string            `json:"status"`
	StatusMessage string            `json:"status_message,omitempty"`
	Labels        map[string]string `json:"labels"`
	Attributes    map[string]string `json:"attributes,omitempty"`
	Events        []spanEventJSON   `json:"events,omitempty"`
}

type spanEventJSON struct {
	Timestamp  string            `json:"timestamp"`
	Name       string            `json:"name"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

type aggregateJSON struct {
	Labels map[string]string `json:"labels"`
	Value  float64           `json:"value"`
	Count  int64             `json:"count"`
}

type statsJSON struct {
	DurationMS    float64 `json:"duration_ms"`
	BlocksTotal   int     `json:"blocks_total"`
	BlocksScanned int     `json:"blocks_scanned"`
	BlocksPruned  int     `json:"blocks_pruned"`
	RowsScanned   int     `json:"rows_scanned"`
	RowsMatched   int     `json:"rows_matched"`
	Truncated     bool    `json:"truncated"`
}

type queryResponse struct {
	Target     string          `json:"target"`
	Logs       []logJSON       `json:"logs,omitempty"`
	Spans      []spanJSON      `json:"spans,omitempty"`
	Aggregates []aggregateJSON `json:"aggregates,omitempty"`
	NextCursor string          `json:"next_cursor,omitempty"`
	HasMore    bool            `json:"has_more"`
	Stats      statsJSON       `json:"stats"`
}

type waterfallJSON struct {
	TraceID       string              `json:"trace_id"`
	StartTime     string              `json:"start_time"`
	EndTime       string              `json:"end_time"`
	DurationMS    float64             `json:"duration_ms"`
	SpanCount     int                 `json:"span_count"`
	ErrorCount    int                 `json:"error_count"`
	Services      []string            `json:"services"`
	RootService   string              `json:"root_service"`
	RootOperation string              `json:"root_operation"`
	Warnings      []string            `json:"warnings"`
	Spans         []waterfallNodeJSON `json:"spans"`
	Roots         []waterfallNodeJSON `json:"roots"`
}

type waterfallNodeJSON struct {
	TraceID        string              `json:"trace_id"`
	SpanID         string              `json:"span_id"`
	ParentSpanID   string              `json:"parent_span_id,omitempty"`
	Name           string              `json:"name"`
	Service        string              `json:"service"`
	Kind           string              `json:"kind"`
	StartTime      string              `json:"start_time"`
	EndTime        string              `json:"end_time"`
	DurationMS     float64             `json:"duration_ms"`
	SelfTimeMS     float64             `json:"self_time_ms"`
	StartOffsetMS  float64             `json:"start_offset_ms"`
	Depth          int                 `json:"depth"`
	OnCriticalPath bool                `json:"on_critical_path"`
	Orphan         bool                `json:"orphan"`
	ClockSkew      bool                `json:"clock_skew"`
	HasError       bool                `json:"has_error"`
	Status         string              `json:"status"`
	StatusMessage  string              `json:"status_message,omitempty"`
	Labels         map[string]string   `json:"labels"`
	Attributes     map[string]string   `json:"attributes,omitempty"`
	Children       []waterfallNodeJSON `json:"children,omitempty"`
}

type serviceJSON struct {
	Service       string  `json:"service"`
	RequestCount  int     `json:"request_count"`
	ErrorCount    int     `json:"error_count"`
	ErrorRate     float64 `json:"error_rate"`
	AvgDurationMS float64 `json:"avg_duration_ms"`
	P50MS         float64 `json:"p50_ms"`
	P95MS         float64 `json:"p95_ms"`
	P99MS         float64 `json:"p99_ms"`
}

type serviceEdgeJSON struct {
	Source        string  `json:"source"`
	Target        string  `json:"target"`
	CallCount     int     `json:"call_count"`
	ErrorCount    int     `json:"error_count"`
	ErrorRate     float64 `json:"error_rate"`
	AvgDurationMS float64 `json:"avg_duration_ms"`
	P50MS         float64 `json:"p50_ms"`
	P95MS         float64 `json:"p95_ms"`
	P99MS         float64 `json:"p99_ms"`
}

type servicesResponse struct {
	Services []serviceJSON `json:"services"`
}

type graphResponse struct {
	Nodes []serviceJSON     `json:"nodes"`
	Edges []serviceEdgeJSON `json:"edges"`
}

func encodeLogs(entries []model.LogEntry) []logJSON {
	out := make([]logJSON, 0, len(entries))
	for i := range entries {
		entry := entries[i]
		item := logJSON{
			Timestamp:  formatTime(entry.Timestamp),
			Severity:   entry.Severity.String(),
			Service:    entry.Service,
			Body:       entry.Body,
			Labels:     labelsMap(entry.Labels),
			Attributes: cloneMap(entry.Attributes),
		}
		if entry.ObservedTimestamp > 0 {
			item.ObservedTimestamp = formatTime(entry.ObservedTimestamp)
		}
		if !entry.TraceID.IsZero() {
			item.TraceID = entry.TraceID.String()
		}
		if !entry.SpanID.IsZero() {
			item.SpanID = entry.SpanID.String()
		}
		out = append(out, item)
	}
	return out
}

func encodeSpans(spans []model.Span) []spanJSON {
	out := make([]spanJSON, 0, len(spans))
	for i := range spans {
		out = append(out, encodeSpan(spans[i]))
	}
	return out
}

func encodeSpan(span model.Span) spanJSON {
	item := spanJSON{
		TraceID:       span.TraceID.String(),
		SpanID:        span.SpanID.String(),
		Name:          span.Name,
		Service:       span.Service,
		Kind:          span.Kind.String(),
		StartTime:     formatTime(span.StartTime),
		EndTime:       formatTime(span.EndTime),
		DurationMS:    nanosToMillis(nonNegative(span.DurationNanos())),
		Status:        span.StatusCode.String(),
		StatusMessage: span.StatusMessage,
		Labels:        labelsMap(span.Labels),
		Attributes:    cloneMap(span.Attributes),
	}
	if !span.ParentSpanID.IsZero() {
		item.ParentSpanID = span.ParentSpanID.String()
	}
	if len(span.Events) > 0 {
		item.Events = make([]spanEventJSON, 0, len(span.Events))
		for _, ev := range span.Events {
			item.Events = append(item.Events, spanEventJSON{
				Timestamp:  formatTime(ev.Timestamp),
				Name:       ev.Name,
				Attributes: cloneMap(ev.Attributes),
			})
		}
	}
	return item
}

func encodeAggregates(rows []query.AggregateRow) []aggregateJSON {
	out := make([]aggregateJSON, 0, len(rows))
	for _, row := range rows {
		out = append(out, aggregateJSON{
			Labels: labelsMap(row.Labels),
			Value:  row.Value,
			Count:  row.Count,
		})
	}
	return out
}

func encodeStats(stats query.Stats) statsJSON {
	return statsJSON{
		DurationMS:    durationToMillis(stats.Duration),
		BlocksTotal:   stats.BlocksTotal,
		BlocksScanned: stats.BlocksScanned,
		BlocksPruned:  stats.BlocksPruned,
		RowsScanned:   stats.RowsScanned,
		RowsMatched:   stats.RowsMatched,
		Truncated:     stats.Truncated,
	}
}

func encodeWaterfall(wf *trace.Waterfall) waterfallJSON {
	if wf == nil {
		return waterfallJSON{
			Services: []string{},
			Warnings: []string{},
			Spans:    []waterfallNodeJSON{},
			Roots:    []waterfallNodeJSON{},
		}
	}
	flat := wf.Flatten()
	spans := make([]waterfallNodeJSON, 0, len(flat))
	for _, node := range flat {
		spans = append(spans, encodeWaterfallNode(node, false))
	}
	roots := make([]waterfallNodeJSON, 0, len(wf.Roots))
	for _, node := range wf.Roots {
		roots = append(roots, encodeWaterfallNode(node, true))
	}
	services := wf.Services
	if services == nil {
		services = []string{}
	}
	warnings := wf.Warnings
	if warnings == nil {
		warnings = []string{}
	}
	traceID := ""
	if !wf.TraceID.IsZero() {
		traceID = wf.TraceID.String()
	}
	return waterfallJSON{
		TraceID:       traceID,
		StartTime:     formatTime(wf.StartTime),
		EndTime:       formatTime(wf.EndTime),
		DurationMS:    nanosToMillis(wf.Duration),
		SpanCount:     wf.SpanCount,
		ErrorCount:    wf.ErrorCount,
		Services:      services,
		RootService:   wf.RootService,
		RootOperation: wf.RootOperation,
		Warnings:      warnings,
		Spans:         spans,
		Roots:         roots,
	}
}

func encodeWaterfallNode(node *trace.SpanNode, withChildren bool) waterfallNodeJSON {
	if node == nil {
		return waterfallNodeJSON{Labels: map[string]string{}}
	}
	item := waterfallNodeJSON{
		TraceID:        node.Span.TraceID.String(),
		SpanID:         node.Span.SpanID.String(),
		Name:           node.Span.Name,
		Service:        node.Span.Service,
		Kind:           node.Span.Kind.String(),
		StartTime:      formatTime(node.Span.StartTime),
		EndTime:        formatTime(node.Span.EndTime),
		DurationMS:     nanosToMillis(node.Duration),
		SelfTimeMS:     nanosToMillis(node.SelfTime),
		StartOffsetMS:  nanosToMillis(node.StartOffset),
		Depth:          node.Depth,
		OnCriticalPath: node.OnCriticalPath,
		Orphan:         node.Orphan,
		ClockSkew:      node.ClockSkew,
		HasError:       node.HasError,
		Status:         node.Span.StatusCode.String(),
		StatusMessage:  node.Span.StatusMessage,
		Labels:         labelsMap(node.Span.Labels),
		Attributes:     cloneMap(node.Span.Attributes),
	}
	if !node.Span.ParentSpanID.IsZero() {
		item.ParentSpanID = node.Span.ParentSpanID.String()
	}
	if withChildren && len(node.Children) > 0 {
		item.Children = make([]waterfallNodeJSON, 0, len(node.Children))
		for _, child := range node.Children {
			item.Children = append(item.Children, encodeWaterfallNode(child, true))
		}
	}
	return item
}

func encodeService(node trace.ServiceNode) serviceJSON {
	return serviceJSON{
		Service:       node.Service,
		RequestCount:  node.RequestCount,
		ErrorCount:    node.ErrorCount,
		ErrorRate:     node.ErrorRate,
		AvgDurationMS: node.AvgDuration / float64(1e6),
		P50MS:         node.P50 / float64(1e6),
		P95MS:         node.P95 / float64(1e6),
		P99MS:         node.P99 / float64(1e6),
	}
}

func encodeServices(nodes []trace.ServiceNode) []serviceJSON {
	out := make([]serviceJSON, 0, len(nodes))
	for _, node := range nodes {
		out = append(out, encodeService(node))
	}
	return out
}

func encodeGraph(graph *trace.ServiceGraph) graphResponse {
	resp := graphResponse{
		Nodes: []serviceJSON{},
		Edges: []serviceEdgeJSON{},
	}
	if graph == nil {
		return resp
	}
	resp.Nodes = encodeServices(graph.Nodes)
	resp.Edges = make([]serviceEdgeJSON, 0, len(graph.Edges))
	for _, edge := range graph.Edges {
		resp.Edges = append(resp.Edges, serviceEdgeJSON{
			Source:        edge.Source,
			Target:        edge.Target,
			CallCount:     edge.CallCount,
			ErrorCount:    edge.ErrorCount,
			ErrorRate:     edge.ErrorRate,
			AvgDurationMS: edge.AvgDuration / float64(1e6),
			P50MS:         edge.P50 / float64(1e6),
			P95MS:         edge.P95 / float64(1e6),
			P99MS:         edge.P99 / float64(1e6),
		})
	}
	return resp
}

func labelsMap(labels model.Labels) map[string]string {
	out := make(map[string]string, len(labels))
	for _, lab := range labels.Canonical() {
		out[lab.Key] = lab.Value
	}
	return out
}

func cloneMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func nonNegative(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}
