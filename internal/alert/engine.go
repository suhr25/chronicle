package alert

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/suhr25/chronicle/internal/cql"
	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/query"
)

const (
	defaultHistorySize = 500
	schedulerTick      = 200 * time.Millisecond
)

// Querier executes CQL for alert evaluation.
type Querier interface {
	Execute(ctx context.Context, req query.Request) (*query.Result, error)
}

// Stats is a snapshot of alerting engine counters.
type Stats struct {
	RulesTotal       int   `json:"rules_total"`
	RulesEnabled     int   `json:"rules_enabled"`
	AlertsFiring     int   `json:"alerts_firing"`
	AlertsPending    int   `json:"alerts_pending"`
	EvaluationsTotal int64 `json:"evaluations_total"`
	WebhooksSent     int64 `json:"webhooks_sent"`
	WebhooksFailed   int64 `json:"webhooks_failed"`
}

// Event is one recorded alert state transition.
type Event struct {
	ID        string            `json:"id"`
	RuleID    string            `json:"rule_id"`
	RuleName  string            `json:"rule_name"`
	GroupKey  string            `json:"group_key"`
	From      string            `json:"from"`
	To        string            `json:"to"`
	Value     float64           `json:"value"`
	Threshold float64           `json:"threshold"`
	Condition string            `json:"condition"`
	Severity  string            `json:"severity"`
	Labels    map[string]string `json:"labels,omitempty"`
	At        time.Time         `json:"at"`
	Notified  bool              `json:"notified"`
}

// ActiveAlert is a currently pending or firing series.
type ActiveAlert struct {
	RuleID      string            `json:"rule_id"`
	RuleName    string            `json:"rule_name"`
	GroupKey    string            `json:"group_key"`
	State       string            `json:"state"`
	Severity    string            `json:"severity"`
	Value       float64           `json:"value"`
	Threshold   float64           `json:"threshold"`
	Condition   string            `json:"condition"`
	Labels      map[string]string `json:"labels,omitempty"`
	StartedAt   time.Time         `json:"started_at"`
	EvaluatedAt time.Time         `json:"evaluated_at"`
}

// SeriesResult is the outcome of evaluating one group of a rule.
type SeriesResult struct {
	GroupKey string            `json:"group_key"`
	State    string            `json:"state"`
	Value    float64           `json:"value"`
	Breached bool              `json:"breached"`
	Labels   map[string]string `json:"labels,omitempty"`
}

// EvalResult is the outcome of evaluating one rule.
type EvalResult struct {
	RuleID      string         `json:"rule_id"`
	RuleName    string         `json:"rule_name"`
	EvaluatedAt time.Time      `json:"evaluated_at"`
	Series      []SeriesResult `json:"series"`
}

type instanceKey struct {
	ruleID   string
	groupKey string
}

type instance struct {
	ruleID      string
	ruleName    string
	groupKey    string
	state       string
	value       float64
	labels      map[string]string
	pendingAt   time.Time
	firingAt    time.Time
	lastNotify  time.Time
	evaluatedAt time.Time
}

type pendingNotify struct {
	rule    Rule
	payload Payload
	eventID string
}

// Engine evaluates rules on a schedule and tracks alert state.
type Engine struct {
	store    *Store
	query    Querier
	notify   Notifier
	now      func() time.Time
	log      *slog.Logger
	historyN int

	mu        sync.Mutex
	instances map[instanceKey]*instance
	history   []Event
	lastEval  map[string]time.Time

	evaluations    atomic.Int64
	webhooksSent   atomic.Int64
	webhooksFailed atomic.Int64

	runMu   sync.Mutex
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	started bool
	closed  bool
}

// EngineOptions configures Engine dependencies.
type EngineOptions struct {
	Store       *Store
	Query       Querier
	Notifier    Notifier
	Now         func() time.Time
	Logger      *slog.Logger
	HistorySize int
}

// NewEngine constructs an evaluation engine.
func NewEngine(opts EngineOptions) *Engine {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	historyN := opts.HistorySize
	if historyN <= 0 {
		historyN = defaultHistorySize
	}
	notify := opts.Notifier
	if notify == nil {
		notify = NewDispatcher(DispatcherOptions{})
	}
	store := opts.Store
	if store == nil {
		store = NewMemoryStore()
	}
	return &Engine{
		store:     store,
		query:     opts.Query,
		notify:    notify,
		now:       now,
		log:       log,
		historyN:  historyN,
		instances: make(map[instanceKey]*instance),
		history:   make([]Event, 0, historyN),
		lastEval:  make(map[string]time.Time),
	}
}

// Start launches the background evaluation scheduler.
func (e *Engine) Start(ctx context.Context) error {
	if e == nil {
		return ErrNilEngine
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	e.runMu.Lock()
	defer e.runMu.Unlock()
	if e.closed {
		return ErrClosed
	}
	if e.started {
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	e.cancel = cancel
	e.started = true
	e.wg.Add(1)
	go e.loop(runCtx)
	return nil
}

// Running reports whether the evaluation loop is active.
func (e *Engine) Running() bool {
	if e == nil {
		return false
	}
	e.runMu.Lock()
	defer e.runMu.Unlock()
	return e.started && !e.closed
}

// Stop halts the scheduler and waits for the loop to exit.
func (e *Engine) Stop(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.runMu.Lock()
	cancel := e.cancel
	e.cancel = nil
	e.started = false
	e.closed = true
	e.runMu.Unlock()
	if cancel != nil {
		cancel()
	}
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) loop(ctx context.Context) {
	defer e.wg.Done()
	e.evaluateDue(ctx)
	ticker := time.NewTicker(schedulerTick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.evaluateDue(ctx)
		}
	}
}

func (e *Engine) evaluateDue(ctx context.Context) {
	if e.store == nil {
		return
	}
	now := e.now()
	for _, rule := range e.store.List() {
		if ctx.Err() != nil {
			return
		}
		if !rule.Enabled {
			continue
		}
		e.mu.Lock()
		last := e.lastEval[rule.ID]
		e.mu.Unlock()
		if !last.IsZero() && now.Sub(last) < rule.Interval {
			continue
		}
		if _, err := e.EvaluateRule(ctx, rule.ID); err != nil && ctx.Err() == nil {
			e.log.Error("alert evaluation failed", "rule_id", rule.ID, "error", err)
		}
	}
}

// EvaluateRule runs one rule immediately and returns the series results.
func (e *Engine) EvaluateRule(ctx context.Context, id string) (*EvalResult, error) {
	if e == nil {
		return nil, ErrNilEngine
	}
	if e.store == nil {
		return nil, ErrNilStore
	}
	if e.query == nil {
		return nil, ErrNilQuery
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rule, err := e.store.Get(id)
	if err != nil {
		return nil, err
	}

	now := e.now().UTC()
	series, err := e.querySeries(ctx, rule, now)
	if err != nil {
		return nil, err
	}

	e.evaluations.Add(1)
	e.mu.Lock()
	e.lastEval[rule.ID] = now
	notes := e.applySeriesLocked(rule, series, now)
	result := e.resultLocked(rule, series, now)
	e.mu.Unlock()

	e.dispatch(ctx, notes)
	return result, nil
}

// ClearRule drops live state for ruleID after a delete or disable.
func (e *Engine) ClearRule(ruleID string) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for key := range e.instances {
		if key.ruleID == ruleID {
			delete(e.instances, key)
		}
	}
	delete(e.lastEval, ruleID)
}

// Active returns currently pending and firing alerts.
func (e *Engine) Active() []ActiveAlert {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]ActiveAlert, 0)
	for _, inst := range e.instances {
		if inst.state != StatePending && inst.state != StateFiring {
			continue
		}
		started := inst.pendingAt
		if inst.state == StateFiring && !inst.firingAt.IsZero() {
			started = inst.firingAt
		}
		out = append(out, ActiveAlert{
			RuleID:      inst.ruleID,
			RuleName:    inst.ruleName,
			GroupKey:    inst.groupKey,
			State:       inst.state,
			Severity:    "",
			Value:       inst.value,
			Labels:      cloneLabels(inst.labels),
			StartedAt:   started,
			EvaluatedAt: inst.evaluatedAt,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].RuleID == out[j].RuleID {
			return out[i].GroupKey < out[j].GroupKey
		}
		return out[i].RuleID < out[j].RuleID
	})
	if e.store != nil {
		for i := range out {
			if rule, err := e.store.Get(out[i].RuleID); err == nil {
				out[i].Severity = rule.Severity
				out[i].Threshold = rule.Threshold
				out[i].Condition = rule.Condition
			}
		}
	}
	return out
}

// History returns recent state transitions, oldest first.
func (e *Engine) History() []Event {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Event, len(e.history))
	copy(out, e.history)
	return out
}

// Stats returns live engine counters.
func (e *Engine) Stats() Stats {
	if e == nil {
		return Stats{}
	}
	var stats Stats
	if e.store != nil {
		rules := e.store.List()
		stats.RulesTotal = len(rules)
		for _, rule := range rules {
			if rule.Enabled {
				stats.RulesEnabled++
			}
		}
	}
	e.mu.Lock()
	for _, inst := range e.instances {
		switch inst.state {
		case StateFiring:
			stats.AlertsFiring++
		case StatePending:
			stats.AlertsPending++
		}
	}
	e.mu.Unlock()
	stats.EvaluationsTotal = e.evaluations.Load()
	stats.WebhooksSent = e.webhooksSent.Load()
	stats.WebhooksFailed = e.webhooksFailed.Load()
	return stats
}

type seriesSample struct {
	groupKey string
	value    float64
	labels   map[string]string
}

func (e *Engine) querySeries(ctx context.Context, rule Rule, now time.Time) ([]seriesSample, error) {
	parsed, err := cql.Parse(rule.Query)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	end := now.UnixNano()
	start := now.Add(-rule.Window).UnixNano()
	if start < 0 {
		start = 0
	}
	result, err := e.query.Execute(ctx, query.Request{
		Query:  rule.Query,
		Start:  start,
		End:    end,
		Target: queryTarget(rule.Target),
		Limit:  query.MaxResultLimit,
	})
	if err != nil {
		return nil, err
	}
	if result == nil {
		result = &query.Result{}
	}
	if isAggregateQuery(parsed) {
		return aggregateSeries(result.Aggregates), nil
	}
	return []seriesSample{{
		groupKey: "",
		value:    float64(result.Stats.RowsMatched),
		labels:   map[string]string{},
	}}, nil
}

func isAggregateQuery(parsed *cql.Query) bool {
	if parsed == nil {
		return false
	}
	for _, stage := range parsed.Pipeline {
		switch stage.(type) {
		case *cql.AggregateStage, *cql.TopStage:
			return true
		}
	}
	return false
}

func aggregateSeries(rows []query.AggregateRow) []seriesSample {
	if len(rows) == 0 {
		return []seriesSample{{groupKey: "", value: 0, labels: map[string]string{}}}
	}
	grouped := false
	for _, row := range rows {
		if len(row.Labels) > 0 {
			grouped = true
			break
		}
	}
	if !grouped {
		return []seriesSample{{
			groupKey: "",
			value:    rows[0].Value,
			labels:   map[string]string{},
		}}
	}
	out := make([]seriesSample, 0, len(rows))
	for _, row := range rows {
		labels := labelsFromModel(row.Labels)
		out = append(out, seriesSample{
			groupKey: formatGroupKey(labels),
			value:    row.Value,
			labels:   labels,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].groupKey < out[j].groupKey })
	return out
}

func labelsFromModel(labels model.Labels) map[string]string {
	out := make(map[string]string, len(labels))
	for _, lab := range labels.Canonical() {
		out[lab.Key] = lab.Value
	}
	return out
}

func formatGroupKey(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+labels[k])
	}
	return strings.Join(parts, ",")
}

func (e *Engine) applySeriesLocked(rule Rule, series []seriesSample, now time.Time) []pendingNotify {
	seen := make(map[string]struct{}, len(series))
	notes := make([]pendingNotify, 0)
	for _, sample := range series {
		seen[sample.groupKey] = struct{}{}
		notes = append(notes, e.transitionLocked(rule, sample, now)...)
	}
	for key, inst := range e.instances {
		if key.ruleID != rule.ID {
			continue
		}
		if _, ok := seen[key.groupKey]; ok {
			continue
		}
		notes = append(notes, e.transitionLocked(rule, seriesSample{
			groupKey: inst.groupKey,
			value:    0,
			labels:   cloneLabels(inst.labels),
		}, now)...)
	}
	return notes
}

func (e *Engine) transitionLocked(rule Rule, sample seriesSample, now time.Time) []pendingNotify {
	key := instanceKey{ruleID: rule.ID, groupKey: sample.groupKey}
	inst, ok := e.instances[key]
	if !ok {
		inst = &instance{
			ruleID:   rule.ID,
			ruleName: rule.Name,
			groupKey: sample.groupKey,
			state:    StateOK,
			labels:   cloneLabels(sample.labels),
		}
		e.instances[key] = inst
	}
	inst.ruleName = rule.Name
	inst.value = sample.value
	inst.labels = mergeLabels(rule.Labels, sample.labels)
	inst.evaluatedAt = now

	breached := compare(sample.value, rule.Condition, rule.Threshold)
	from := inst.state
	notes := make([]pendingNotify, 0, 1)

	switch inst.state {
	case StateOK, StateResolved, "":
		if !breached {
			inst.state = StateOK
			break
		}
		if rule.For <= 0 {
			inst.state = StateFiring
			inst.firingAt = now
			inst.pendingAt = now
			inst.lastNotify = now
			e.recordLocked(rule, inst, from, StateFiring, now, true)
			notes = append(notes, e.notification(rule, inst, StateFiring, now, nil))
			break
		}
		inst.state = StatePending
		inst.pendingAt = now
		e.recordLocked(rule, inst, from, StatePending, now, false)
	case StatePending:
		if !breached {
			inst.state = StateOK
			inst.pendingAt = time.Time{}
			e.recordLocked(rule, inst, from, StateOK, now, false)
			break
		}
		if now.Sub(inst.pendingAt) >= rule.For {
			inst.state = StateFiring
			inst.firingAt = now
			inst.lastNotify = now
			e.recordLocked(rule, inst, from, StateFiring, now, true)
			notes = append(notes, e.notification(rule, inst, StateFiring, now, nil))
		}
	case StateFiring:
		if !breached {
			resolvedAt := now
			inst.state = StateResolved
			e.recordLocked(rule, inst, from, StateResolved, now, true)
			notes = append(notes, e.notification(rule, inst, StateResolved, now, &resolvedAt))
			inst.state = StateOK
			inst.firingAt = time.Time{}
			inst.pendingAt = time.Time{}
			break
		}
		if rule.Cooldown <= 0 || now.Sub(inst.lastNotify) >= rule.Cooldown {
			inst.lastNotify = now
			e.recordLocked(rule, inst, StateFiring, StateFiring, now, true)
			notes = append(notes, e.notification(rule, inst, StateFiring, now, nil))
		}
	}

	if inst.state == StateOK {
		delete(e.instances, key)
	}
	return notes
}

func (e *Engine) notification(rule Rule, inst *instance, state string, now time.Time, resolvedAt *time.Time) pendingNotify {
	eventID, err := newID()
	if err != nil {
		eventID = fmt.Sprintf("%s-%d", rule.ID, now.UnixNano())
	}
	started := inst.pendingAt
	if !inst.firingAt.IsZero() {
		started = inst.firingAt
	}
	summary := fmt.Sprintf("%s is %s: value %g %s %g", rule.Name, state, inst.value, rule.Condition, rule.Threshold)
	if inst.groupKey != "" {
		summary = fmt.Sprintf("%s [%s] is %s: value %g %s %g", rule.Name, inst.groupKey, state, inst.value, rule.Condition, rule.Threshold)
	}
	return pendingNotify{
		rule:    rule,
		eventID: eventID,
		payload: Payload{
			EventID:     eventID,
			RuleID:      rule.ID,
			RuleName:    rule.Name,
			State:       state,
			Severity:    rule.Severity,
			Value:       inst.value,
			Threshold:   rule.Threshold,
			Condition:   rule.Condition,
			GroupKey:    inst.groupKey,
			Labels:      cloneLabels(inst.labels),
			StartedAt:   started,
			EvaluatedAt: now,
			ResolvedAt:  resolvedAt,
			Summary:     summary,
		},
	}
}

func (e *Engine) recordLocked(rule Rule, inst *instance, from, to string, now time.Time, notified bool) {
	id, err := newID()
	if err != nil {
		id = fmt.Sprintf("%s-%d", rule.ID, now.UnixNano())
	}
	event := Event{
		ID:        id,
		RuleID:    rule.ID,
		RuleName:  rule.Name,
		GroupKey:  inst.groupKey,
		From:      from,
		To:        to,
		Value:     inst.value,
		Threshold: rule.Threshold,
		Condition: rule.Condition,
		Severity:  rule.Severity,
		Labels:    cloneLabels(inst.labels),
		At:        now,
		Notified:  notified,
	}
	if len(e.history) >= e.historyN {
		copy(e.history, e.history[1:])
		e.history[len(e.history)-1] = event
		return
	}
	e.history = append(e.history, event)
}

func (e *Engine) resultLocked(rule Rule, series []seriesSample, now time.Time) *EvalResult {
	out := &EvalResult{
		RuleID:      rule.ID,
		RuleName:    rule.Name,
		EvaluatedAt: now,
		Series:      make([]SeriesResult, 0, len(series)),
	}
	for _, sample := range series {
		state := StateOK
		if inst, ok := e.instances[instanceKey{ruleID: rule.ID, groupKey: sample.groupKey}]; ok {
			state = inst.state
		}
		out.Series = append(out.Series, SeriesResult{
			GroupKey: sample.groupKey,
			State:    state,
			Value:    sample.value,
			Breached: compare(sample.value, rule.Condition, rule.Threshold),
			Labels:   mergeLabels(rule.Labels, sample.labels),
		})
	}
	return out
}

func (e *Engine) dispatch(ctx context.Context, notes []pendingNotify) {
	if e.notify == nil {
		return
	}
	for _, note := range notes {
		if note.rule.WebhookURL == "" {
			continue
		}
		if err := e.notify.Notify(ctx, note.rule, note.payload); err != nil {
			e.webhooksFailed.Add(1)
			e.log.Error("alert webhook failed", "rule_id", note.rule.ID, "error", err)
			continue
		}
		e.webhooksSent.Add(1)
	}
}
