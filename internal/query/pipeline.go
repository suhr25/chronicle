package query

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/model"
)

type pipelineResult struct {
	logs       []model.LogEntry
	spans      []model.Span
	aggregates []AggregateRow
	aggregated bool
	truncated  bool
}

func applyPipeline(plan *Plan, logs []model.LogEntry, spans []model.Span) (pipelineResult, error) {
	out := pipelineResult{logs: logs, spans: spans}
	limit := plan.DefaultLimit
	explicitLimit := false

	for _, stage := range plan.Pipeline {
		switch s := stage.(type) {
		case *cql.AggregateStage:
			if out.aggregated {
				return pipelineResult{}, fmt.Errorf("%w: aggregate after aggregate", ErrUnsupportedStage)
			}
			rows, err := aggregateRows(plan.Target, s, out.logs, out.spans)
			if err != nil {
				return pipelineResult{}, err
			}
			out.aggregates = rows
			out.logs = nil
			out.spans = nil
			out.aggregated = true
		case *cql.TopStage:
			rows := topRows(plan.Target, s, out)
			out.aggregates = rows
			out.logs = nil
			out.spans = nil
			out.aggregated = true
		case *cql.SortStage:
			sortResults(plan.Target, s, &out)
		case *cql.LimitStage:
			if s != nil && s.N > 0 {
				limit = s.N
				explicitLimit = true
			}
		default:
			return pipelineResult{}, fmt.Errorf("%w: %T", ErrUnsupportedStage, stage)
		}
	}

	if !explicitLimit && limit <= 0 {
		limit = DefaultResultLimit
	}
	if plan.MaxLimit > 0 && limit > plan.MaxLimit {
		limit = plan.MaxLimit
	}
	if limit <= 0 {
		limit = DefaultResultLimit
	}
	applyLimit(limit, &out)
	return out, nil
}

func aggregateRows(target cql.Target, stage *cql.AggregateStage, logs []model.LogEntry, spans []model.Span) ([]AggregateRow, error) {
	if stage == nil {
		return nil, fmt.Errorf("%w: nil aggregate", ErrInvalidRequest)
	}
	groups := map[string]*aggGroup{}
	order := make([]string, 0)

	add := func(labels model.Labels, value float64, hasValue bool) {
		key := labels.String()
		g, ok := groups[key]
		if !ok {
			g = &aggGroup{labels: labels}
			groups[key] = g
			order = append(order, key)
		}
		g.count++
		if hasValue {
			g.values = append(g.values, value)
		}
	}

	switch target {
	case cql.TargetLogs:
		for i := range logs {
			labels := groupLabelsLog(&logs[i], stage.By)
			value, ok := aggValueLog(&logs[i], stage)
			add(labels, value, ok)
		}
	case cql.TargetSpans:
		for i := range spans {
			labels := groupLabelsSpan(&spans[i], stage.By)
			value, ok := aggValueSpan(&spans[i], stage)
			add(labels, value, ok)
		}
	case cql.TargetAuto:
		return nil, fmt.Errorf("%w: unresolved target", ErrInvalidRequest)
	default:
		return nil, fmt.Errorf("%w: unresolved target", ErrInvalidRequest)
	}

	rows := make([]AggregateRow, 0, len(order))
	for _, key := range order {
		g := groups[key]
		value, ok := finishAggregate(stage, g)
		if !ok {
			continue
		}
		rows = append(rows, AggregateRow{Labels: g.labels, Value: value, Count: g.count})
	}
	sortAggregateRows(rows, "", false)
	return rows, nil
}

type aggGroup struct {
	labels model.Labels
	count  int64
	values []float64
}

func aggValueLog(entry *model.LogEntry, stage *cql.AggregateStage) (float64, bool) {
	switch stage.Func {
	case cql.AggCount, cql.AggRate:
		return 1, true
	case cql.AggSum, cql.AggAvg, cql.AggMin, cql.AggMax, cql.AggP50, cql.AggP90, cql.AggP95, cql.AggP99:
		fv := logField(entry, stage.Field)
		if !fv.present || !fv.hasNum {
			return 0, false
		}
		return fv.num, true
	default:
		return 0, false
	}
}

func aggValueSpan(span *model.Span, stage *cql.AggregateStage) (float64, bool) {
	switch stage.Func {
	case cql.AggCount, cql.AggRate:
		return 1, true
	case cql.AggSum, cql.AggAvg, cql.AggMin, cql.AggMax, cql.AggP50, cql.AggP90, cql.AggP95, cql.AggP99:
		fv := spanField(span, stage.Field)
		if !fv.present || !fv.hasNum {
			return 0, false
		}
		return fv.num, true
	default:
		return 0, false
	}
}

func finishAggregate(stage *cql.AggregateStage, g *aggGroup) (float64, bool) {
	switch stage.Func {
	case cql.AggCount:
		return float64(g.count), true
	case cql.AggRate:
		seconds := stage.Window.Seconds()
		if seconds <= 0 {
			return 0, false
		}
		return float64(g.count) / seconds, true
	case cql.AggSum:
		if len(g.values) == 0 {
			return 0, false
		}
		var sum float64
		for _, v := range g.values {
			sum += v
		}
		return sum, true
	case cql.AggAvg:
		if len(g.values) == 0 {
			return 0, false
		}
		var sum float64
		for _, v := range g.values {
			sum += v
		}
		return sum / float64(len(g.values)), true
	case cql.AggMin:
		if len(g.values) == 0 {
			return 0, false
		}
		lowest := g.values[0]
		for _, v := range g.values[1:] {
			if v < lowest {
				lowest = v
			}
		}
		return lowest, true
	case cql.AggMax:
		if len(g.values) == 0 {
			return 0, false
		}
		highest := g.values[0]
		for _, v := range g.values[1:] {
			if v > highest {
				highest = v
			}
		}
		return highest, true
	case cql.AggP50:
		return percentile(g.values, 50)
	case cql.AggP90:
		return percentile(g.values, 90)
	case cql.AggP95:
		return percentile(g.values, 95)
	case cql.AggP99:
		return percentile(g.values, 99)
	default:
		return 0, false
	}
}

func percentile(values []float64, p float64) (float64, bool) {
	if len(values) == 0 {
		return 0, false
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
	return sorted[rank-1], true
}

func topRows(target cql.Target, stage *cql.TopStage, in pipelineResult) []AggregateRow {
	if stage == nil || stage.N <= 0 {
		return nil
	}
	var rows []AggregateRow
	if in.aggregated {
		rows = regroupAggregates(in.aggregates, stage.By)
	} else {
		fake := &cql.AggregateStage{Func: cql.AggCount, By: []string{stage.By}}
		rows, _ = aggregateRows(target, fake, in.logs, in.spans)
	}
	sortAggregateRows(rows, "", true)
	if len(rows) > stage.N {
		rows = rows[:stage.N]
	}
	return rows
}

func regroupAggregates(rows []AggregateRow, by string) []AggregateRow {
	groups := map[string]*AggregateRow{}
	order := make([]string, 0)
	for _, row := range rows {
		label := ""
		if v, ok := row.Labels.Get(by); ok {
			label = v
		} else if strings.EqualFold(by, "value") {
			label = strconv.FormatFloat(row.Value, 'f', -1, 64)
		}
		key := label
		g, ok := groups[key]
		if !ok {
			copied := AggregateRow{
				Labels: model.NewLabels(by, label),
			}
			groups[key] = &copied
			g = groups[key]
			order = append(order, key)
		}
		g.Count += row.Count
		g.Value += row.Value
	}
	out := make([]AggregateRow, 0, len(order))
	for _, key := range order {
		out = append(out, *groups[key])
	}
	return out
}

func sortResults(target cql.Target, stage *cql.SortStage, out *pipelineResult) {
	if stage == nil {
		return
	}
	if out.aggregated {
		sortAggregateRows(out.aggregates, stage.Field, stage.Desc)
		return
	}
	switch target {
	case cql.TargetLogs:
		sortLogs(out.logs, stage.Field, stage.Desc)
	case cql.TargetSpans:
		sortSpans(out.spans, stage.Field, stage.Desc)
	case cql.TargetAuto:
	}
}

func sortLogs(logs []model.LogEntry, field string, desc bool) {
	sort.SliceStable(logs, func(i, j int) bool {
		cmp := compareLogSort(&logs[i], &logs[j], field)
		if desc {
			return cmp > 0
		}
		return cmp < 0
	})
}

func sortSpans(spans []model.Span, field string, desc bool) {
	sort.SliceStable(spans, func(i, j int) bool {
		cmp := compareSpanSort(&spans[i], &spans[j], field)
		if desc {
			return cmp > 0
		}
		return cmp < 0
	})
}

func compareLogSort(a, b *model.LogEntry, field string) int {
	if field == "" {
		return compareInt64(a.Timestamp, b.Timestamp)
	}
	return compareFieldValues(logField(a, field), logField(b, field))
}

func compareSpanSort(a, b *model.Span, field string) int {
	if field == "" {
		return compareInt64(a.StartTime, b.StartTime)
	}
	return compareFieldValues(spanField(a, field), spanField(b, field))
}

func compareFieldValues(a, b fieldValue) int {
	if a.hasNum && b.hasNum {
		switch {
		case a.num < b.num:
			return -1
		case a.num > b.num:
			return 1
		default:
			return 0
		}
	}
	switch {
	case a.raw < b.raw:
		return -1
	case a.raw > b.raw:
		return 1
	default:
		return 0
	}
}

func compareInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func sortAggregateRows(rows []AggregateRow, field string, desc bool) {
	sort.SliceStable(rows, func(i, j int) bool {
		cmp := compareAggregate(rows[i], rows[j], field)
		if cmp == 0 {
			cmp = strings.Compare(rows[i].Labels.String(), rows[j].Labels.String())
		}
		if desc {
			return cmp > 0
		}
		return cmp < 0
	})
}

func compareAggregate(a, b AggregateRow, field string) int {
	if field == "" || strings.EqualFold(field, "value") || strings.EqualFold(field, "count") {
		if strings.EqualFold(field, "count") {
			return compareInt64(a.Count, b.Count)
		}
		switch {
		case a.Value < b.Value:
			return -1
		case a.Value > b.Value:
			return 1
		default:
			return 0
		}
	}
	av, _ := a.Labels.Get(field)
	bv, _ := b.Labels.Get(field)
	return strings.Compare(av, bv)
}

func applyLimit(limit int, out *pipelineResult) {
	if limit <= 0 {
		return
	}
	if out.aggregated {
		if len(out.aggregates) > limit {
			out.aggregates = out.aggregates[:limit]
			out.truncated = true
		}
		return
	}
	if len(out.logs) > limit {
		out.logs = out.logs[:limit]
		out.truncated = true
	}
	if len(out.spans) > limit {
		out.spans = out.spans[:limit]
		out.truncated = true
	}
}

func groupLabelsLog(entry *model.LogEntry, by []string) model.Labels {
	if len(by) == 0 {
		return nil
	}
	pairs := make([]string, 0, len(by)*2)
	for _, key := range by {
		pairs = append(pairs, key, logField(entry, key).raw)
	}
	return model.NewLabels(pairs...)
}

func groupLabelsSpan(span *model.Span, by []string) model.Labels {
	if len(by) == 0 {
		return nil
	}
	pairs := make([]string, 0, len(by)*2)
	for _, key := range by {
		pairs = append(pairs, key, spanField(span, key).raw)
	}
	return model.NewLabels(pairs...)
}

func sortMatchedLogs(logs []model.LogEntry) {
	sortLogs(logs, "", false)
}

func sortMatchedSpans(spans []model.Span) {
	sortSpans(spans, "", false)
}
