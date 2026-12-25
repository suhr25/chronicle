package trace

import (
	"fmt"
	"sort"

	"github.com/suhr25/chronicle/internal/model"
)

// SpanNode is one span in an assembled waterfall tree.
type SpanNode struct {
	Span           model.Span
	Children       []*SpanNode
	Depth          int
	StartOffset    int64
	Duration       int64
	SelfTime       int64
	OnCriticalPath bool
	HasError       bool
	ClockSkew      bool
	Orphan         bool
}

// Waterfall is a parent-child assembly of every span in a trace.
type Waterfall struct {
	TraceID       model.TraceID
	StartTime     int64
	EndTime       int64
	Duration      int64
	SpanCount     int
	ErrorCount    int
	Services      []string
	RootService   string
	RootOperation string
	Warnings      []string
	Roots         []*SpanNode
}

type interval struct {
	start int64
	end   int64
}

// BuildWaterfall assembles spans into a deterministic parent-child waterfall.
// An empty input returns a non-nil waterfall with zero counts.
func BuildWaterfall(spans []model.Span) *Waterfall {
	wf := &Waterfall{
		Services: []string{},
		Warnings: []string{},
		Roots:    []*SpanNode{},
	}
	if len(spans) == 0 {
		return wf
	}

	ordered := uniqueSortedSpans(spans)
	if len(ordered) == 0 {
		return wf
	}
	nodes := make(map[model.SpanID]*SpanNode, len(ordered))
	for i := range ordered {
		span := ordered[i]
		nodes[span.SpanID] = &SpanNode{Span: span, Children: []*SpanNode{}}
	}

	warnings := make([]string, 0)
	roots := make([]*SpanNode, 0)
	for i := range ordered {
		span := ordered[i]
		node := nodes[span.SpanID]
		parentID := span.ParentSpanID
		switch {
		case parentID.IsZero():
			roots = append(roots, node)
		case parentID == span.SpanID:
			warnings = append(warnings, fmt.Sprintf("cycle detected involving span %s", span.SpanID))
		default:
			parent, ok := nodes[parentID]
			if !ok {
				node.Orphan = true
				roots = append(roots, node)
				warnings = append(warnings, fmt.Sprintf("orphan span %s missing parent %s", span.SpanID, parentID))
				continue
			}
			parent.Children = append(parent.Children, node)
		}
	}

	sortNodes(roots)
	for _, node := range nodes {
		sortNodes(node.Children)
	}

	visited := make(map[model.SpanID]struct{}, len(nodes))
	roots = linkForest(roots, visited)
	for i := range ordered {
		span := ordered[i]
		if _, ok := visited[span.SpanID]; ok {
			continue
		}
		node := nodes[span.SpanID]
		warnings = append(warnings, fmt.Sprintf("cycle detected involving span %s", span.SpanID))
		roots = append(roots, linkForest([]*SpanNode{node}, visited)...)
		sortNodes(roots)
	}
	for _, node := range nodes {
		sortNodes(node.Children)
	}

	wf.TraceID = ordered[0].TraceID
	wf.SpanCount = len(ordered)
	wf.StartTime = ordered[0].StartTime
	wf.EndTime = ordered[0].EndTime
	services := make(map[string]struct{})
	mixedTrace := false
	for i := range ordered {
		span := ordered[i]
		if span.TraceID != wf.TraceID {
			mixedTrace = true
		}
		if span.StartTime < wf.StartTime {
			wf.StartTime = span.StartTime
		}
		if span.EndTime > wf.EndTime {
			wf.EndTime = span.EndTime
		}
		if span.StatusCode == model.SpanStatusError {
			wf.ErrorCount++
		}
		if span.Service != "" {
			services[span.Service] = struct{}{}
		}
	}
	if mixedTrace {
		warnings = append(warnings, "spans contain mixed trace ids")
	}
	wf.Duration = nonNegative(wf.EndTime - wf.StartTime)
	wf.Services = sortedKeys(services)
	wf.Roots = roots

	trueRoots := 0
	for _, root := range roots {
		if !root.Orphan {
			trueRoots++
		}
	}
	if trueRoots > 1 {
		warnings = append(warnings, "multiple root spans")
	}

	primary := primaryRoot(roots)
	if primary != nil {
		wf.RootService = primary.Span.Service
		wf.RootOperation = primary.Span.Name
	}

	for _, root := range roots {
		assignMetrics(root, 0, wf.StartTime, nil, &warnings)
	}
	markCriticalPath(roots)
	wf.Warnings = uniqueSortedStrings(warnings)
	return wf
}

// Flatten returns every span node in pre-order DFS traversal.
func (w *Waterfall) Flatten() []*SpanNode {
	if w == nil || len(w.Roots) == 0 {
		return []*SpanNode{}
	}
	out := make([]*SpanNode, 0, w.SpanCount)
	var walk func(*SpanNode)
	walk = func(node *SpanNode) {
		if node == nil {
			return
		}
		out = append(out, node)
		for _, child := range node.Children {
			walk(child)
		}
	}
	for _, root := range w.Roots {
		walk(root)
	}
	return out
}

func uniqueSortedSpans(spans []model.Span) []model.Span {
	ordered := make([]model.Span, len(spans))
	copy(ordered, spans)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].StartTime != ordered[j].StartTime {
			return ordered[i].StartTime < ordered[j].StartTime
		}
		return compareSpanID(ordered[i].SpanID, ordered[j].SpanID) < 0
	})
	seen := make(map[model.SpanID]struct{}, len(ordered))
	unique := make([]model.Span, 0, len(ordered))
	for i := range ordered {
		id := ordered[i].SpanID
		if id.IsZero() {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, ordered[i])
	}
	return unique
}

func linkForest(roots []*SpanNode, visited map[model.SpanID]struct{}) []*SpanNode {
	kept := make([]*SpanNode, 0, len(roots))
	for _, root := range roots {
		if _, ok := visited[root.Span.SpanID]; ok {
			continue
		}
		trimCycles(root, visited)
		kept = append(kept, root)
	}
	return kept
}

func trimCycles(node *SpanNode, visited map[model.SpanID]struct{}) {
	visited[node.Span.SpanID] = struct{}{}
	kept := node.Children[:0]
	for _, child := range node.Children {
		if _, ok := visited[child.Span.SpanID]; ok {
			continue
		}
		trimCycles(child, visited)
		kept = append(kept, child)
	}
	node.Children = kept
}

func sortNodes(nodes []*SpanNode) {
	sort.SliceStable(nodes, func(i, j int) bool {
		if nodes[i].Span.StartTime != nodes[j].Span.StartTime {
			return nodes[i].Span.StartTime < nodes[j].Span.StartTime
		}
		return compareSpanID(nodes[i].Span.SpanID, nodes[j].Span.SpanID) < 0
	})
}

func primaryRoot(roots []*SpanNode) *SpanNode {
	var chosen *SpanNode
	for _, root := range roots {
		if root.Orphan {
			continue
		}
		if chosen == nil || earlierNode(root, chosen) {
			chosen = root
		}
	}
	if chosen != nil {
		return chosen
	}
	for _, root := range roots {
		if chosen == nil || earlierNode(root, chosen) {
			chosen = root
		}
	}
	return chosen
}

func earlierNode(a, b *SpanNode) bool {
	if a.Span.StartTime != b.Span.StartTime {
		return a.Span.StartTime < b.Span.StartTime
	}
	return compareSpanID(a.Span.SpanID, b.Span.SpanID) < 0
}

func assignMetrics(node *SpanNode, depth int, traceStart int64, parent *SpanNode, warnings *[]string) {
	node.Depth = depth
	node.StartOffset = node.Span.StartTime - traceStart
	node.Duration = nonNegative(node.Span.DurationNanos())
	node.HasError = node.Span.StatusCode == model.SpanStatusError
	if parent != nil {
		if node.Span.StartTime < parent.Span.StartTime || node.Span.EndTime > parent.Span.EndTime {
			node.ClockSkew = true
			*warnings = append(*warnings, fmt.Sprintf("clock skew: span %s is outside parent %s", node.Span.SpanID, parent.Span.SpanID))
		}
	}
	for _, child := range node.Children {
		assignMetrics(child, depth+1, traceStart, node, warnings)
	}
	node.SelfTime = selfTime(node)
}

func selfTime(node *SpanNode) int64 {
	if node.Duration == 0 {
		return 0
	}
	parentStart := node.Span.StartTime
	parentEnd := node.Span.EndTime
	if parentEnd < parentStart {
		return 0
	}
	clipped := make([]interval, 0, len(node.Children))
	for _, child := range node.Children {
		start := child.Span.StartTime
		end := child.Span.EndTime
		if end < start {
			continue
		}
		if start < parentStart {
			start = parentStart
		}
		if end > parentEnd {
			end = parentEnd
		}
		if end > start {
			clipped = append(clipped, interval{start: start, end: end})
		}
	}
	busy := unionDuration(clipped)
	self := node.Duration - busy
	if self < 0 {
		return 0
	}
	return self
}

func unionDuration(intervals []interval) int64 {
	if len(intervals) == 0 {
		return 0
	}
	sort.Slice(intervals, func(i, j int) bool {
		if intervals[i].start != intervals[j].start {
			return intervals[i].start < intervals[j].start
		}
		return intervals[i].end < intervals[j].end
	})
	cur := intervals[0]
	var total int64
	for _, next := range intervals[1:] {
		if next.start <= cur.end {
			if next.end > cur.end {
				cur.end = next.end
			}
			continue
		}
		total += cur.end - cur.start
		cur = next
	}
	total += cur.end - cur.start
	return total
}

func markCriticalPath(roots []*SpanNode) {
	if len(roots) == 0 {
		return
	}
	bestRoot := roots[0]
	bestEnd := subtreeMaxEnd(bestRoot)
	for _, root := range roots[1:] {
		end := subtreeMaxEnd(root)
		if end > bestEnd || (end == bestEnd && laterEndingRoot(root, bestRoot)) {
			bestRoot = root
			bestEnd = end
		}
	}
	markCriticalNode(bestRoot)
}

func laterEndingRoot(a, b *SpanNode) bool {
	if a.Span.EndTime != b.Span.EndTime {
		return a.Span.EndTime > b.Span.EndTime
	}
	if a.Span.StartTime != b.Span.StartTime {
		return a.Span.StartTime > b.Span.StartTime
	}
	return compareSpanID(a.Span.SpanID, b.Span.SpanID) > 0
}

func subtreeMaxEnd(node *SpanNode) int64 {
	maxEnd := node.Span.EndTime
	for _, child := range node.Children {
		if end := subtreeMaxEnd(child); end > maxEnd {
			maxEnd = end
		}
	}
	return maxEnd
}

func markCriticalNode(node *SpanNode) {
	node.OnCriticalPath = true
	if len(node.Children) == 0 {
		return
	}
	best := node.Children[0]
	for _, child := range node.Children[1:] {
		if child.Span.EndTime > best.Span.EndTime {
			best = child
			continue
		}
		if child.Span.EndTime == best.Span.EndTime && laterEndingRoot(child, best) {
			best = child
		}
	}
	markCriticalNode(best)
}

func nonNegative(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func compareSpanID(a, b model.SpanID) int {
	for i := 0; i < len(a); i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}

func sortedKeys(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for key := range set {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func uniqueSortedStrings(values []string) []string {
	if len(values) == 0 {
		return []string{}
	}
	sort.Strings(values)
	out := values[:1]
	for _, value := range values[1:] {
		if value != out[len(out)-1] {
			out = append(out, value)
		}
	}
	return out
}
