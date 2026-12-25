package alert

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/query"
	"github.com/suhr25/chronicle/internal/storage"
)

func TestPendingClearsWithoutNotification(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC))
	notes := &recordNotifier{}
	q := &fakeQuery{value: 12}
	eng, rule := startEvalEngine(t, clock, q, notes, Rule{
		Name:      "errors",
		Query:     `logs | count`,
		Condition: ConditionGT,
		Threshold: 10,
		For:       time.Minute,
		Cooldown:  5 * time.Minute,
		Enabled:   true,
	})

	res, err := eng.EvaluateRule(context.Background(), rule.ID)
	if err != nil {
		t.Fatalf("EvaluateRule: %v", err)
	}
	if len(res.Series) != 1 || res.Series[0].State != StatePending {
		t.Fatalf("first eval = %+v", res.Series)
	}
	if notes.count() != 0 {
		t.Fatalf("pending must not notify, got %d", notes.count())
	}

	clock.Advance(30 * time.Second)
	q.setValue(3)
	res, err = eng.EvaluateRule(context.Background(), rule.ID)
	if err != nil {
		t.Fatalf("EvaluateRule clear: %v", err)
	}
	if len(res.Series) != 1 || res.Series[0].State != StateOK {
		t.Fatalf("cleared eval = %+v", res.Series)
	}
	if notes.count() != 0 {
		t.Fatalf("cleared pending must not notify, got %d", notes.count())
	}
	if got := eng.Active(); len(got) != 0 {
		t.Fatalf("active = %+v", got)
	}
}

func TestFiringCooldownRenotifyAndResolve(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC))
	notes := &recordNotifier{}
	q := &fakeQuery{value: 20}
	eng, rule := startEvalEngine(t, clock, q, notes, Rule{
		Name:       "latency",
		Query:      `logs | count`,
		Condition:  ConditionGT,
		Threshold:  10,
		For:        time.Minute,
		Cooldown:   2 * time.Minute,
		WebhookURL: "http://example.invalid/hook",
		Enabled:    true,
	})

	if _, err := eng.EvaluateRule(context.Background(), rule.ID); err != nil {
		t.Fatalf("pending eval: %v", err)
	}
	if notes.count() != 0 {
		t.Fatalf("pending notified %d", notes.count())
	}

	clock.Advance(time.Minute)
	res, err := eng.EvaluateRule(context.Background(), rule.ID)
	if err != nil {
		t.Fatalf("fire eval: %v", err)
	}
	if res.Series[0].State != StateFiring {
		t.Fatalf("state = %s, want firing", res.Series[0].State)
	}
	if notes.count() != 1 || notes.last().State != StateFiring {
		t.Fatalf("firing notes = %+v", notes.snapshot())
	}

	clock.Advance(time.Minute)
	if _, evalErr := eng.EvaluateRule(context.Background(), rule.ID); evalErr != nil {
		t.Fatalf("cooldown eval: %v", evalErr)
	}
	if notes.count() != 1 {
		t.Fatalf("cooldown re-notified early: %d", notes.count())
	}

	clock.Advance(time.Minute)
	if _, evalErr := eng.EvaluateRule(context.Background(), rule.ID); evalErr != nil {
		t.Fatalf("renotify eval: %v", evalErr)
	}
	if notes.count() != 2 || notes.last().State != StateFiring {
		t.Fatalf("renotify notes = %+v", notes.snapshot())
	}

	clock.Advance(time.Second)
	q.setValue(1)
	res, err = eng.EvaluateRule(context.Background(), rule.ID)
	if err != nil {
		t.Fatalf("resolve eval: %v", err)
	}
	if res.Series[0].State != StateOK {
		t.Fatalf("resolved live state = %s", res.Series[0].State)
	}
	if notes.count() != 3 || notes.last().State != StateResolved {
		t.Fatalf("resolve notes = %+v", notes.snapshot())
	}
	if notes.last().ResolvedAt == nil {
		t.Fatal("resolved payload missing resolved_at")
	}
}

func TestImmediateFireWhenForIsZero(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC))
	notes := &recordNotifier{}
	q := &fakeQuery{value: 5}
	eng, rule := startEvalEngine(t, clock, q, notes, Rule{
		Name:       "immediate",
		Query:      `logs | count`,
		Condition:  ConditionGTE,
		Threshold:  5,
		For:        0,
		Cooldown:   time.Minute,
		WebhookURL: "http://example.invalid/hook",
		Enabled:    true,
	})

	res, err := eng.EvaluateRule(context.Background(), rule.ID)
	if err != nil {
		t.Fatalf("EvaluateRule: %v", err)
	}
	if res.Series[0].State != StateFiring {
		t.Fatalf("state = %s, want firing", res.Series[0].State)
	}
	if notes.count() != 1 {
		t.Fatalf("notes = %d, want 1", notes.count())
	}
}

func TestGroupedAndFilterQueries(t *testing.T) {
	t.Parallel()

	store, qe := openAlertQuery(t)
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	writeAlertLog(t, store, "api", "timeout", now.Add(-time.Minute), model.SeverityError)
	writeAlertLog(t, store, "api", "timeout again", now.Add(-30*time.Second), model.SeverityError)
	writeAlertLog(t, store, "web", "ok", now.Add(-20*time.Second), model.SeverityInfo)

	clock := newFakeClock(now)
	notes := &recordNotifier{}
	rules := NewMemoryStore()
	eng := NewEngine(EngineOptions{
		Store:    rules,
		Query:    qe,
		Notifier: notes,
		Now:      clock.Now,
	})

	grouped, err := rules.Create(Rule{
		Name:       "by service",
		Query:      `logs | count by (service)`,
		Condition:  ConditionGT,
		Threshold:  1,
		For:        0,
		Cooldown:   time.Minute,
		WebhookURL: "http://example.invalid/hook",
		Window:     5 * time.Minute,
		Enabled:    true,
	})
	if err != nil {
		t.Fatalf("create grouped: %v", err)
	}
	res, err := eng.EvaluateRule(context.Background(), grouped.ID)
	if err != nil {
		t.Fatalf("grouped eval: %v", err)
	}
	if len(res.Series) != 2 {
		t.Fatalf("grouped series = %+v", res.Series)
	}
	states := map[string]string{}
	for _, series := range res.Series {
		states[series.GroupKey] = series.State
	}
	if states["service=api"] != StateFiring {
		t.Fatalf("api state = %s", states["service=api"])
	}
	if states["service=web"] != StateOK {
		t.Fatalf("web state = %s", states["service=web"])
	}

	filter, err := rules.Create(Rule{
		Name:      "error count",
		Query:     `logs severity>=error`,
		Condition: ConditionGT,
		Threshold: 1,
		For:       0,
		Cooldown:  time.Minute,
		Window:    5 * time.Minute,
		Enabled:   true,
	})
	if err != nil {
		t.Fatalf("create filter: %v", err)
	}
	res, err = eng.EvaluateRule(context.Background(), filter.ID)
	if err != nil {
		t.Fatalf("filter eval: %v", err)
	}
	if len(res.Series) != 1 || res.Series[0].Value != 2 || res.Series[0].State != StateFiring {
		t.Fatalf("filter series = %+v", res.Series)
	}
}

func TestEngineStartStopAndStats(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Now().UTC())
	q := &fakeQuery{value: 0}
	rules := NewMemoryStore()
	rule, err := rules.Create(Rule{
		Name:      "idle",
		Query:     `logs | count`,
		Condition: ConditionGT,
		Threshold: 10,
		Interval:  time.Hour,
		Enabled:   true,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	eng := NewEngine(EngineOptions{Store: rules, Query: q, Now: clock.Now})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if eng.Stats().EvaluationsTotal > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	stats := eng.Stats()
	if stats.EvaluationsTotal == 0 {
		t.Fatal("scheduler did not evaluate")
	}
	if stats.RulesTotal != 1 || stats.RulesEnabled != 1 {
		t.Fatalf("stats = %+v", stats)
	}
	if _, err := rules.Get(rule.ID); err != nil {
		t.Fatalf("rule missing: %v", err)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := eng.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func startEvalEngine(t *testing.T, clock *fakeClock, q Querier, notes Notifier, rule Rule) (*Engine, Rule) {
	t.Helper()
	store := NewMemoryStore()
	created, err := store.Create(rule)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	eng := NewEngine(EngineOptions{
		Store:    store,
		Query:    q,
		Notifier: notes,
		Now:      clock.Now,
	})
	return eng, created
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock(t time.Time) *fakeClock { return &fakeClock{t: t} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type fakeQuery struct {
	mu    sync.Mutex
	value float64
}

func (q *fakeQuery) setValue(v float64) {
	q.mu.Lock()
	q.value = v
	q.mu.Unlock()
}

func (q *fakeQuery) Execute(context.Context, query.Request) (*query.Result, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return &query.Result{
		Aggregates: []query.AggregateRow{{Value: q.value, Count: int64(q.value)}},
	}, nil
}

type recordNotifier struct {
	mu    sync.Mutex
	calls []Payload
}

func (n *recordNotifier) Notify(_ context.Context, _ Rule, payload Payload) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.calls = append(n.calls, payload)
	return nil
}

func (n *recordNotifier) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.calls)
}

func (n *recordNotifier) last() Payload {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.calls) == 0 {
		return Payload{}
	}
	return n.calls[len(n.calls)-1]
}

func (n *recordNotifier) snapshot() []Payload {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]Payload, len(n.calls))
	copy(out, n.calls)
	return out
}

func openAlertQuery(t *testing.T) (*storage.Engine, *query.Engine) {
	t.Helper()
	eng, err := storage.Open(storage.Config{
		DataDir:        t.TempDir(),
		FlushThreshold: 64 << 20,
		FlushInterval:  -1,
		WALSyncMode:    storage.WALSyncAlways,
		WALSegmentSize: 64 << 10,
		ShardCount:     4,
		FlushOnClose:   storage.Bool(true),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	return eng, query.New(eng, query.Options{DefaultLimit: query.MaxResultLimit})
}

func writeAlertLog(t *testing.T, eng *storage.Engine, service, body string, ts time.Time, sev model.Severity) {
	t.Helper()
	entry := model.LogEntry{
		Timestamp:         ts.UnixNano(),
		ObservedTimestamp: ts.UnixNano(),
		Severity:          sev,
		Service:           service,
		Body:              body,
		Labels:            model.NewLabels("env", "prod"),
	}
	if err := eng.AppendLog(context.Background(), entry); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
}
