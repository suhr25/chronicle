package trace

import (
	"strings"

	"github.com/suhr25/chronicle/internal/model"
)

func testTraceID(b byte) model.TraceID {
	var id model.TraceID
	id[15] = b
	return id
}

func testSpanID(n int) model.SpanID {
	var id model.SpanID
	id[6] = byte(n >> 8)
	id[7] = byte(n)
	return id
}

func spanAt(trace byte, id, parent int, service, name string, start, end int64, status model.SpanStatusCode) model.Span {
	span := model.Span{
		TraceID:    testTraceID(trace),
		SpanID:     testSpanID(id),
		Name:       name,
		Service:    service,
		Kind:       model.SpanKindServer,
		StartTime:  start,
		EndTime:    end,
		StatusCode: status,
		Labels:     model.NewLabels("env", "test"),
	}
	if parent != 0 {
		span.ParentSpanID = testSpanID(parent)
	}
	return span
}

func nodeByID(nodes []*SpanNode, id int) *SpanNode {
	want := testSpanID(id)
	for _, node := range nodes {
		if node.Span.SpanID == want {
			return node
		}
	}
	return nil
}

func flattenIDs(nodes []*SpanNode) []int {
	out := make([]int, len(nodes))
	for i, node := range nodes {
		out[i] = int(node.Span.SpanID[6])<<8 | int(node.Span.SpanID[7])
	}
	return out
}

func containsWarning(warnings []string, substr string) bool {
	for _, warning := range warnings {
		if strings.Contains(warning, substr) {
			return true
		}
	}
	return false
}
