package loadgen

import (
	"encoding/hex"
	"fmt"
	"math/rand"
	"strconv"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

const (
	serviceGateway      = "api-gateway"
	serviceAuth         = "auth-service"
	serviceOrder        = "order-service"
	servicePayment      = "payment-service"
	serviceInventory    = "inventory-service"
	servicePostgres     = "postgres-db"
	serviceNotification = "notification-service"
)

// Batch is one correlated set of traces, spans, and logs.
type Batch struct {
	Traces []model.TraceID
	Spans  []model.Span
	Logs   []model.LogEntry
}

type spanDraft struct {
	service    string
	name       string
	kind       model.SpanKind
	route      string
	statusCode int
}

// GenerateBatch builds cfg.BatchSize correlated traces using rng.
func GenerateBatch(rng *rand.Rand, cfg Config, now time.Time) (Batch, error) {
	normalized, err := cfg.withDefaults()
	if err != nil {
		return Batch{}, err
	}
	if rng == nil {
		rng = newRand(normalized.Seed, 0)
	}
	if now.IsZero() {
		now = normalized.Now()
	}

	out := Batch{
		Traces: make([]model.TraceID, 0, normalized.BatchSize),
		Spans:  make([]model.Span, 0, normalized.BatchSize*13),
		Logs:   make([]model.LogEntry, 0, normalized.BatchSize*26),
	}
	for i := 0; i < normalized.BatchSize; i++ {
		trace := generateTrace(rng, normalized, now)
		out.Traces = append(out.Traces, trace.Traces[0])
		out.Spans = append(out.Spans, trace.Spans...)
		out.Logs = append(out.Logs, trace.Logs...)
	}
	return out, nil
}

func generateTrace(rng *rand.Rand, cfg Config, now time.Time) Batch {
	traceID := randomTraceID(rng)
	requestID := randomHex(rng, 8)
	failed := rng.Float64() < cfg.ErrorRate
	slow := rng.Float64() < cfg.ErrorRate
	failAt := ""
	if failed {
		failAt = pickFailure(rng)
	}

	scale := 1.0
	if slow {
		scale = 8 + rng.Float64()*7
	}

	rootStart := now.Add(-time.Duration(rng.Intn(25)) * time.Millisecond)
	cursor := rootStart.Add(time.Millisecond)

	rootID := randomSpanID(rng)
	authClientID := randomSpanID(rng)
	authServerID := randomSpanID(rng)
	orderClientID := randomSpanID(rng)
	orderServerID := randomSpanID(rng)
	payClientID := randomSpanID(rng)
	payServerID := randomSpanID(rng)
	invClientID := randomSpanID(rng)
	invServerID := randomSpanID(rng)
	dbClientID := randomSpanID(rng)
	dbServerID := randomSpanID(rng)
	noteClientID := randomSpanID(rng)
	noteServerID := randomSpanID(rng)

	authStart := cursor
	authDur := latency(rng, 8*time.Millisecond, scale)
	authEnd := authStart.Add(authDur)
	cursor = authEnd.Add(time.Millisecond)

	orderStart := cursor
	payStart := orderStart.Add(2 * time.Millisecond)
	payDur := latency(rng, 22*time.Millisecond, scale)
	payEnd := payStart.Add(payDur)

	invStart := payEnd.Add(time.Millisecond)
	dbStart := invStart.Add(time.Millisecond)
	dbDur := latency(rng, 4*time.Millisecond, scale)
	dbEnd := dbStart.Add(dbDur)
	invDur := dbEnd.Sub(invStart) + latency(rng, 6*time.Millisecond, scale)
	invEnd := invStart.Add(invDur)

	noteStart := invEnd.Add(time.Millisecond)
	noteDur := latency(rng, 12*time.Millisecond, scale)
	noteEnd := noteStart.Add(noteDur)

	orderEnd := noteEnd.Add(2 * time.Millisecond)
	rootEnd := orderEnd.Add(2 * time.Millisecond)

	errorMsg := ""
	if failed {
		errorMsg = failAt + " request failed"
	}

	spans := []model.Span{
		makeSpan(traceID, rootID, model.SpanID{}, spanDraft{
			service: serviceGateway, name: "POST /v1/checkout", kind: model.SpanKindServer,
			route: "/v1/checkout", statusCode: statusFor(failed),
		}, rootStart, rootEnd, failed, errorMsg, cfg.Env, requestID),
		makeSpan(traceID, authClientID, rootID, spanDraft{
			service: serviceGateway, name: "GET auth-service /v1/session", kind: model.SpanKindClient,
			route: "/v1/session", statusCode: statusFor(failed && failAt == serviceAuth),
		}, authStart, authEnd, failed && failAt == serviceAuth, errorMsg, cfg.Env, requestID),
		makeSpan(traceID, authServerID, authClientID, spanDraft{
			service: serviceAuth, name: "GET /v1/session", kind: model.SpanKindServer,
			route: "/v1/session", statusCode: statusFor(failed && failAt == serviceAuth),
		}, authStart.Add(500*time.Microsecond), authEnd.Add(-500*time.Microsecond), failed && failAt == serviceAuth, errorMsg, cfg.Env, requestID),
		makeSpan(traceID, orderClientID, rootID, spanDraft{
			service: serviceGateway, name: "POST order-service /v1/orders", kind: model.SpanKindClient,
			route: "/v1/orders", statusCode: statusFor(failed && failAt != serviceAuth),
		}, orderStart, orderEnd, failed && failAt != serviceAuth, errorMsg, cfg.Env, requestID),
		makeSpan(traceID, orderServerID, orderClientID, spanDraft{
			service: serviceOrder, name: "POST /v1/orders", kind: model.SpanKindServer,
			route: "/v1/orders", statusCode: statusFor(failed && failAt != serviceAuth),
		}, orderStart.Add(400*time.Microsecond), orderEnd.Add(-400*time.Microsecond), failed && failAt != serviceAuth, errorMsg, cfg.Env, requestID),
		makeSpan(traceID, payClientID, orderServerID, spanDraft{
			service: serviceOrder, name: "POST payment-service /v1/charge", kind: model.SpanKindClient,
			route: "/v1/charge", statusCode: statusFor(failed && failAt == servicePayment),
		}, payStart, payEnd, failed && failAt == servicePayment, errorMsg, cfg.Env, requestID),
		makeSpan(traceID, payServerID, payClientID, spanDraft{
			service: servicePayment, name: "POST /v1/charge", kind: model.SpanKindServer,
			route: "/v1/charge", statusCode: statusFor(failed && failAt == servicePayment),
		}, payStart.Add(400*time.Microsecond), payEnd.Add(-400*time.Microsecond), failed && failAt == servicePayment, errorMsg, cfg.Env, requestID),
		makeSpan(traceID, invClientID, orderServerID, spanDraft{
			service: serviceOrder, name: "POST inventory-service /v1/reserve", kind: model.SpanKindClient,
			route: "/v1/reserve", statusCode: statusFor(failed && (failAt == serviceInventory || failAt == servicePostgres)),
		}, invStart, invEnd, failed && (failAt == serviceInventory || failAt == servicePostgres), errorMsg, cfg.Env, requestID),
		makeSpan(traceID, invServerID, invClientID, spanDraft{
			service: serviceInventory, name: "POST /v1/reserve", kind: model.SpanKindServer,
			route: "/v1/reserve", statusCode: statusFor(failed && (failAt == serviceInventory || failAt == servicePostgres)),
		}, invStart.Add(400*time.Microsecond), invEnd.Add(-400*time.Microsecond), failed && (failAt == serviceInventory || failAt == servicePostgres), errorMsg, cfg.Env, requestID),
		makeSpan(traceID, dbClientID, invServerID, spanDraft{
			service: serviceInventory, name: "SELECT postgres-db inventory", kind: model.SpanKindClient,
			route: "inventory", statusCode: statusFor(failed && failAt == servicePostgres),
		}, dbStart, dbEnd, failed && failAt == servicePostgres, errorMsg, cfg.Env, requestID),
		makeSpan(traceID, dbServerID, dbClientID, spanDraft{
			service: servicePostgres, name: "SELECT inventory", kind: model.SpanKindServer,
			route: "inventory", statusCode: statusFor(failed && failAt == servicePostgres),
		}, dbStart.Add(200*time.Microsecond), dbEnd.Add(-200*time.Microsecond), failed && failAt == servicePostgres, errorMsg, cfg.Env, requestID),
		makeSpan(traceID, noteClientID, orderServerID, spanDraft{
			service: serviceOrder, name: "POST notification-service /v1/notify", kind: model.SpanKindClient,
			route: "/v1/notify", statusCode: statusFor(failed && failAt == serviceNotification),
		}, noteStart, noteEnd, failed && failAt == serviceNotification, errorMsg, cfg.Env, requestID),
		makeSpan(traceID, noteServerID, noteClientID, spanDraft{
			service: serviceNotification, name: "POST /v1/notify", kind: model.SpanKindServer,
			route: "/v1/notify", statusCode: statusFor(failed && failAt == serviceNotification),
		}, noteStart.Add(400*time.Microsecond), noteEnd.Add(-400*time.Microsecond), failed && failAt == serviceNotification, errorMsg, cfg.Env, requestID),
	}

	if failed && failAt == serviceAuth {
		propagateAuthFailure(spans, errorMsg)
	}

	logs := make([]model.LogEntry, 0, len(spans)*2)
	for i := range spans {
		logs = append(logs, logsForSpan(spans[i], requestID, cfg.Env)...)
	}

	return Batch{
		Traces: []model.TraceID{traceID},
		Spans:  spans,
		Logs:   logs,
	}
}

func propagateAuthFailure(spans []model.Span, message string) {
	for i := range spans {
		if spans[i].Service == serviceGateway && spans[i].ParentSpanID.IsZero() {
			spans[i].StatusCode = model.SpanStatusError
			spans[i].StatusMessage = message
			spans[i].Attributes["status_code"] = "401"
			spans[i].Labels = replaceLabel(spans[i].Labels, "status_code", "401")
		}
	}
}

func makeSpan(traceID model.TraceID, spanID, parent model.SpanID, draft spanDraft, start, end time.Time, failed bool, message, env, requestID string) model.Span {
	if end.Before(start) {
		end = start
	}
	status := model.SpanStatusOk
	statusMessage := ""
	code := draft.statusCode
	if failed {
		status = model.SpanStatusError
		statusMessage = message
		if code < 400 {
			code = 500
		}
	}
	latencyMS := float64(end.Sub(start)) / float64(time.Millisecond)
	labels := model.NewLabels(
		"env", env,
		"route", draft.route,
		"status_code", strconv.Itoa(code),
		"request_id", requestID,
	)
	attrs := map[string]string{
		"http.route":       draft.route,
		"http.status_code": strconv.Itoa(code),
		"latency_ms":       strconv.FormatFloat(latencyMS, 'f', 3, 64),
		"request_id":       requestID,
		"status_code":      strconv.Itoa(code),
	}
	return model.Span{
		TraceID:       traceID,
		SpanID:        spanID,
		ParentSpanID:  parent,
		Name:          draft.name,
		Service:       draft.service,
		Kind:          draft.kind,
		StartTime:     start.UnixNano(),
		EndTime:       end.UnixNano(),
		StatusCode:    status,
		StatusMessage: statusMessage,
		Labels:        labels,
		Attributes:    attrs,
	}
}

func logsForSpan(span model.Span, requestID, env string) []model.LogEntry {
	latencyMS := float64(span.DurationNanos()) / float64(time.Millisecond)
	route, _ := span.Labels.Get("route")
	statusCode, _ := span.Labels.Get("status_code")
	startSev := model.SeverityInfo
	endSev := model.SeverityInfo
	endBody := fmt.Sprintf("%s %s completed", span.Service, span.Name)
	if span.StatusCode == model.SpanStatusError {
		endSev = model.SeverityError
		endBody = fmt.Sprintf("%s %s failed: %s", span.Service, span.Name, span.StatusMessage)
	} else if latencyMS > 150 {
		endSev = model.SeverityWarn
		endBody = fmt.Sprintf("%s %s slow request", span.Service, span.Name)
	}

	labels := model.NewLabels(
		"env", env,
		"route", route,
		"status_code", statusCode,
		"request_id", requestID,
		"latency_ms", strconv.FormatFloat(latencyMS, 'f', 3, 64),
	)
	attrs := map[string]string{
		"latency_ms":  strconv.FormatFloat(latencyMS, 'f', 3, 64),
		"request_id":  requestID,
		"route":       route,
		"status_code": statusCode,
		"env":         env,
	}
	start := model.LogEntry{
		Timestamp:         span.StartTime,
		ObservedTimestamp: span.StartTime,
		Severity:          startSev,
		Service:           span.Service,
		Body:              fmt.Sprintf("%s %s started", span.Service, span.Name),
		TraceID:           span.TraceID,
		SpanID:            span.SpanID,
		Labels:            labels,
		Attributes:        cloneAttrs(attrs),
	}
	end := model.LogEntry{
		Timestamp:         span.EndTime,
		ObservedTimestamp: span.EndTime,
		Severity:          endSev,
		Service:           span.Service,
		Body:              endBody,
		TraceID:           span.TraceID,
		SpanID:            span.SpanID,
		Labels:            labels.Clone(),
		Attributes:        cloneAttrs(attrs),
	}
	return []model.LogEntry{start, end}
}

func pickFailure(rng *rand.Rand) string {
	options := []string{serviceAuth, servicePayment, serviceInventory, servicePostgres, serviceNotification}
	return options[rng.Intn(len(options))]
}

func statusFor(failed bool) int {
	if failed {
		return 500
	}
	return 200
}

func latency(rng *rand.Rand, base time.Duration, scale float64) time.Duration {
	jitter := 0.75 + rng.Float64()*0.5
	d := time.Duration(float64(base) * jitter * scale)
	if d < time.Millisecond {
		return time.Millisecond
	}
	return d
}

func randomTraceID(rng *rand.Rand) model.TraceID {
	var id model.TraceID
	for id.IsZero() {
		_, _ = rng.Read(id[:])
	}
	return id
}

func randomSpanID(rng *rand.Rand) model.SpanID {
	var id model.SpanID
	for id.IsZero() {
		_, _ = rng.Read(id[:])
	}
	return id
}

func randomHex(rng *rand.Rand, n int) string {
	buf := make([]byte, n)
	_, _ = rng.Read(buf)
	return hex.EncodeToString(buf)
}

func newRand(seed int64, worker int) *rand.Rand {
	if seed == 0 {
		seed = time.Now().UnixNano() + int64(worker+1)*9973
	} else {
		seed += int64(worker) * 1_000_003
	}
	return rand.New(rand.NewSource(seed))
}

func replaceLabel(labels model.Labels, key, value string) model.Labels {
	out := labels.Clone()
	for i := range out {
		if out[i].Key == key {
			out[i].Value = value
			return out.Canonical()
		}
	}
	return append(out, model.Label{Key: key, Value: value}).Canonical()
}

func cloneAttrs(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
