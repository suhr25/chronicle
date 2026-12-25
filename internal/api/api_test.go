package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/ingest"
	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
)

func TestQueryLogsSpansAndAggregates(t *testing.T) {
	t.Parallel()

	env := startAPI(t)
	now := time.Now().UTC().Add(-2 * time.Minute)
	writeLog(t, env.store, logAt("api", "alpha timeout", now, model.SeverityError, "4bf92f3577b34da6a3ce929d0e0e4736"))
	writeLog(t, env.store, logAt("web", "bravo", now.Add(time.Second), model.SeverityInfo, ""))
	writeSpan(t, env.store, spanAt("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7", "", "api", "GET /pay", now, 250*time.Millisecond, model.SpanStatusError))
	writeSpan(t, env.store, spanAt("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "00f067aa0ba902b8", "", "web", "GET /health", now.Add(time.Second), 20*time.Millisecond, model.SpanStatusOk))

	logs := getQuery(t, env.server.URL, url.Values{
		"query": {`logs service="api" ~"timeout"`},
		"start": {now.Add(-time.Minute).Format(time.RFC3339Nano)},
		"end":   {now.Add(time.Minute).Format(time.RFC3339Nano)},
	})
	if logs.Target != "logs" || len(logs.Logs) != 1 {
		t.Fatalf("logs response = %+v", logs)
	}
	if logs.Logs[0].Body != "alpha timeout" || logs.Logs[0].Severity != "error" {
		t.Fatalf("log = %+v", logs.Logs[0])
	}
	if logs.Logs[0].TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("trace_id = %q", logs.Logs[0].TraceID)
	}
	if logs.Logs[0].Labels["env"] != "prod" {
		t.Fatalf("labels = %+v", logs.Logs[0].Labels)
	}
	if _, err := time.Parse(time.RFC3339Nano, logs.Logs[0].Timestamp); err != nil {
		t.Fatalf("timestamp %q: %v", logs.Logs[0].Timestamp, err)
	}
	if logs.Stats.RowsMatched != 1 {
		t.Fatalf("stats = %+v", logs.Stats)
	}

	spans := postQuery(t, env.server.URL, map[string]any{
		"q":      `spans duration>200ms status=error`,
		"target": "spans",
		"start":  now.Add(-time.Minute).Unix(),
		"end":    now.Add(time.Minute).UnixMilli(),
	})
	if spans.Target != "spans" || len(spans.Spans) != 1 {
		t.Fatalf("spans response = %+v", spans)
	}
	if spans.Spans[0].Name != "GET /pay" || spans.Spans[0].DurationMS < 200 {
		t.Fatalf("span = %+v", spans.Spans[0])
	}
	if spans.Spans[0].SpanID != "00f067aa0ba902b7" {
		t.Fatalf("span_id = %q", spans.Spans[0].SpanID)
	}

	agg := postQuery(t, env.server.URL, map[string]any{
		"query": `logs | count by (service)`,
		"start": "15m",
	})
	if agg.Target != "aggregates" || len(agg.Aggregates) != 2 {
		t.Fatalf("aggregates = %+v", agg)
	}
}

func TestQueryCursorPaginationNoDuplicatesOrSkips(t *testing.T) {
	t.Parallel()

	env := startAPI(t)
	base := time.Now().UTC().Add(-10 * time.Minute)
	const total = 25
	for i := 0; i < total; i++ {
		writeLog(t, env.store, logAt("api", fmt.Sprintf("page-%02d", i), base.Add(time.Duration(i)*time.Second), model.SeverityInfo, ""))
	}

	seen := map[string]int{}
	cursor := ""
	pages := 0
	for {
		values := url.Values{
			"query": {"logs service=\"api\""},
			"limit": {"10"},
			"start": {base.Add(-time.Minute).Format(time.RFC3339)},
			"end":   {base.Add(time.Hour).Format(time.RFC3339)},
		}
		if cursor != "" {
			values.Set("cursor", cursor)
		}
		page := getQuery(t, env.server.URL, values)
		pages++
		if pages == 1 && (len(page.Logs) != 10 || !page.HasMore || page.NextCursor == "") {
			t.Fatalf("first page = %+v", page)
		}
		for _, entry := range page.Logs {
			seen[entry.Body]++
		}
		if !page.HasMore {
			if page.NextCursor != "" {
				t.Fatalf("next_cursor present on last page: %q", page.NextCursor)
			}
			if len(page.Logs) != 5 {
				t.Fatalf("last page size = %d, want 5", len(page.Logs))
			}
			break
		}
		if page.NextCursor == "" {
			t.Fatal("expected next_cursor")
		}
		cursor = page.NextCursor
		if pages > 5 {
			t.Fatal("pagination did not terminate")
		}
	}
	if pages != 3 {
		t.Fatalf("pages = %d, want 3", pages)
	}
	if len(seen) != total {
		t.Fatalf("unique logs = %d, want %d", len(seen), total)
	}
	for i := 0; i < total; i++ {
		body := fmt.Sprintf("page-%02d", i)
		if seen[body] != 1 {
			t.Fatalf("body %q seen %d times", body, seen[body])
		}
	}
}

func TestQuerySpanCursorPagination(t *testing.T) {
	t.Parallel()

	env := startAPI(t)
	base := time.Now().UTC().Add(-5 * time.Minute)
	for i := 0; i < 7; i++ {
		id := fmt.Sprintf("%016x", i+1)
		traceID := fmt.Sprintf("%032x", i+1)
		writeSpan(t, env.store, spanAt(traceID, id, "", "checkout", fmt.Sprintf("op-%d", i), base.Add(time.Duration(i)*time.Second), 15*time.Millisecond, model.SpanStatusOk))
	}

	first := getQuery(t, env.server.URL, url.Values{
		"query":  {"spans"},
		"target": {"spans"},
		"limit":  {"3"},
		"start":  {"1h"},
	})
	if len(first.Spans) != 3 || !first.HasMore {
		t.Fatalf("first span page = %+v", first)
	}
	second := postQuery(t, env.server.URL, map[string]any{
		"query":  "spans",
		"target": "spans",
		"limit":  3,
		"start":  "1h",
		"cursor": first.NextCursor,
	})
	if len(second.Spans) != 3 || !second.HasMore {
		t.Fatalf("second span page = %+v", second)
	}
	third := getQuery(t, env.server.URL, url.Values{
		"q":      {"spans"},
		"target": {"spans"},
		"limit":  {"3"},
		"start":  {"1h"},
		"cursor": {second.NextCursor},
	})
	if len(third.Spans) != 1 || third.HasMore || third.NextCursor != "" {
		t.Fatalf("third span page = %+v", third)
	}

	seen := map[string]int{}
	for _, page := range []queryResponse{first, second, third} {
		for _, span := range page.Spans {
			seen[span.SpanID]++
		}
	}
	if len(seen) != 7 {
		t.Fatalf("unique spans = %d", len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("span %s seen %d times", id, n)
		}
	}
}

func TestQueryDefaultLimitAndCap(t *testing.T) {
	t.Parallel()

	env := startAPI(t)
	base := time.Now().UTC().Add(-3 * time.Minute)
	for i := 0; i < 120; i++ {
		writeLog(t, env.store, logAt("api", fmt.Sprintf("n-%03d", i), base.Add(time.Duration(i)*time.Millisecond), model.SeverityInfo, ""))
	}

	page := getQuery(t, env.server.URL, url.Values{
		"query": {"logs"},
		"start": {"1h"},
	})
	if len(page.Logs) != 100 || !page.HasMore {
		t.Fatalf("default limit page size=%d has_more=%v", len(page.Logs), page.HasMore)
	}

	capped := getQuery(t, env.server.URL, url.Values{
		"query": {"logs"},
		"limit": {"5000"},
		"start": {"1h"},
	})
	if len(capped.Logs) != 120 || capped.HasMore {
		t.Fatalf("capped page size=%d has_more=%v", len(capped.Logs), capped.HasMore)
	}
}

func TestInvalidCQLAndCursorReturnStructured400(t *testing.T) {
	t.Parallel()

	env := startAPI(t)

	resp := doJSON(t, http.MethodGet, env.server.URL+"/v1/query?query="+url.QueryEscape("@@@"), nil)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid CQL status = %d", resp.StatusCode)
	}
	var payload errorResponse
	decodeJSON(t, resp, &payload)
	if payload.Message == "" || payload.Line < 1 || payload.Column < 1 {
		t.Fatalf("parse error payload = %+v", payload)
	}

	resp = doJSON(t, http.MethodPost, env.server.URL+"/v1/query", map[string]any{
		"query": "logs",
		"start": "not-a-time",
	})
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid time status = %d", resp.StatusCode)
	}
	decodeJSON(t, resp, &payload)
	if payload.Message == "" {
		t.Fatalf("time error payload = %+v", payload)
	}

	resp = doJSON(t, http.MethodGet, env.server.URL+"/v1/query?query=logs&cursor=not-a-cursor", nil)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid cursor status = %d", resp.StatusCode)
	}

	resp = doJSON(t, http.MethodGet, env.server.URL+"/v1/query?query=logs&start=1h&end=2h", nil)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("inverted range status = %d", resp.StatusCode)
	}
}

func TestTraceServicesGraphAndStats(t *testing.T) {
	t.Parallel()

	env := startAPI(t)
	now := time.Now().UTC().Add(-time.Minute)
	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	writeSpan(t, env.store, spanAt(traceID, "00f067aa0ba902b7", "", "gateway", "POST /checkout", now, 100*time.Millisecond, model.SpanStatusOk))
	writeSpan(t, env.store, spanAt(traceID, "00f067aa0ba902b8", "00f067aa0ba902b7", "checkout", "place-order", now.Add(10*time.Millisecond), 80*time.Millisecond, model.SpanStatusError))

	resp := doJSON(t, http.MethodGet, env.server.URL+"/v1/traces/"+traceID, nil)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("trace status = %d body=%s", resp.StatusCode, readBody(t, resp))
	}
	var wf waterfallJSON
	decodeJSON(t, resp, &wf)
	if wf.TraceID != traceID || wf.SpanCount != 2 || wf.ErrorCount != 1 {
		t.Fatalf("waterfall = %+v", wf)
	}
	if len(wf.Spans) != 2 || wf.Spans[0].Depth != 0 || wf.Spans[1].Depth != 1 {
		t.Fatalf("waterfall spans = %+v", wf.Spans)
	}
	if !wf.Spans[0].OnCriticalPath || wf.Spans[1].DurationMS <= 0 {
		t.Fatalf("waterfall metrics = %+v", wf.Spans)
	}
	if len(wf.Roots) != 1 || len(wf.Roots[0].Children) != 1 {
		t.Fatalf("waterfall roots = %+v", wf.Roots)
	}

	resp = doJSON(t, http.MethodGet, env.server.URL+"/v1/traces/not-a-trace-id", nil)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid trace status = %d", resp.StatusCode)
	}

	resp = doJSON(t, http.MethodGet, env.server.URL+"/v1/traces/ffffffffffffffffffffffffffffffff", nil)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing trace status = %d", resp.StatusCode)
	}

	resp = doJSON(t, http.MethodGet, env.server.URL+"/v1/services?start=1h", nil)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("services status = %d", resp.StatusCode)
	}
	var services servicesResponse
	decodeJSON(t, resp, &services)
	if len(services.Services) != 2 {
		t.Fatalf("services = %+v", services)
	}
	foundCheckout := false
	for _, svc := range services.Services {
		if svc.Service == "checkout" {
			foundCheckout = true
			if svc.ErrorCount != 1 || svc.RequestCount != 1 || svc.P99MS <= 0 {
				t.Fatalf("checkout service = %+v", svc)
			}
		}
	}
	if !foundCheckout {
		t.Fatalf("missing checkout in %+v", services)
	}

	resp = doJSON(t, http.MethodGet, env.server.URL+"/v1/services/graph?start=1h", nil)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("graph status = %d", resp.StatusCode)
	}
	var graph graphResponse
	decodeJSON(t, resp, &graph)
	if len(graph.Nodes) != 2 || len(graph.Edges) != 1 {
		t.Fatalf("graph = %+v", graph)
	}
	if graph.Edges[0].Source != "gateway" || graph.Edges[0].Target != "checkout" {
		t.Fatalf("edge = %+v", graph.Edges[0])
	}

	resp = doJSON(t, http.MethodGet, env.server.URL+"/v1/stats", nil)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stats status = %d", resp.StatusCode)
	}
	var stats telemetryResponse
	decodeJSON(t, resp, &stats)
	if stats.Storage.SpanCount < 2 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestCORSAndJSONHeaders(t *testing.T) {
	t.Parallel()

	env := startAPI(t)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodOptions, env.server.URL+"/v1/query", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Origin", "http://localhost:3000")
	req.Header.Set("Access-Control-Request-Method", "POST")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("OPTIONS: %v", err)
	}
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("OPTIONS status = %d", resp.StatusCode)
	}
	if resp.Header.Get("Access-Control-Allow-Origin") == "" {
		t.Fatal("missing CORS origin header")
	}

	queryResp := doJSON(t, http.MethodGet, env.server.URL+"/v1/query?query=logs&start=1h", nil)
	defer closeBody(t, queryResp)
	if queryResp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("content-type = %q", queryResp.Header.Get("Content-Type"))
	}
	if queryResp.Header.Get("Access-Control-Allow-Origin") == "" {
		t.Fatal("missing CORS header on query response")
	}
}

func TestQueryConcurrentRace(t *testing.T) {
	t.Parallel()

	env := startAPI(t)
	now := time.Now().UTC().Add(-time.Minute)
	for i := 0; i < 20; i++ {
		writeLog(t, env.store, logAt("api", fmt.Sprintf("race-%d", i), now.Add(time.Duration(i)*time.Millisecond), model.SeverityInfo, ""))
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, env.server.URL+"/v1/query?query="+url.QueryEscape(`logs service="api" | count`)+"&start=1h", nil)
			if err != nil {
				errCh <- err
				return
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("status %d", resp.StatusCode)
				return
			}
			var page queryResponse
			if err := json.NewDecoder(resp.Body).Decode(&page); err != nil {
				errCh <- err
				return
			}
			if page.Target != "aggregates" || len(page.Aggregates) != 1 || page.Aggregates[0].Value != 20 {
				errCh <- fmt.Errorf("unexpected concurrent result: %+v", page)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestRelativeAndUnixTimeBounds(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	start, end, err := resolveWindow("15m", "", now)
	if err != nil {
		t.Fatalf("relative start: %v", err)
	}
	if !end.Equal(now) || !start.Equal(now.Add(-15*time.Minute)) {
		t.Fatalf("window = %s %s", start, end)
	}

	start, end, err = resolveWindow("1700000000", "1700003600000", now)
	if err != nil {
		t.Fatalf("unix bounds: %v", err)
	}
	if start.Unix() != 1700000000 {
		t.Fatalf("unix seconds start = %s", start)
	}
	if end.UnixMilli() != 1700003600000 {
		t.Fatalf("unix millis end = %s", end)
	}

	if _, _, err = resolveWindow("2026-01-02T04:00:00Z", "2026-01-02T03:00:00Z", now); err == nil {
		t.Fatal("expected inverted range error")
	}
}

type apiEnv struct {
	store  *storage.Engine
	server *httptest.Server
}

func startAPI(t *testing.T) apiEnv {
	t.Helper()
	store, err := storage.Open(storage.Config{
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
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	ing, err := ingest.New(ingest.Config{FlushInterval: 10 * time.Millisecond}, store)
	if err != nil {
		t.Fatalf("ingest.New: %v", err)
	}
	ing.Start()
	t.Cleanup(func() { _ = ing.Close(context.Background()) })

	srv := httptest.NewServer(New(store, Options{Ingest: ing}).Handler())
	t.Cleanup(srv.Close)
	return apiEnv{store: store, server: srv}
}

func writeLog(t *testing.T, store *storage.Engine, entry model.LogEntry) {
	t.Helper()
	if err := store.AppendLog(context.Background(), entry); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
}

func writeSpan(t *testing.T, store *storage.Engine, span model.Span) {
	t.Helper()
	if err := store.AppendSpan(context.Background(), span); err != nil {
		t.Fatalf("AppendSpan: %v", err)
	}
}

func logAt(service, body string, ts time.Time, sev model.Severity, traceID string) model.LogEntry {
	entry := model.LogEntry{
		Timestamp:         ts.UnixNano(),
		ObservedTimestamp: ts.UnixNano() + 1,
		Severity:          sev,
		Service:           service,
		Body:              body,
		Labels:            model.NewLabels("env", "prod"),
	}
	if traceID != "" {
		id, err := model.ParseTraceID(traceID)
		if err != nil {
			panic(err)
		}
		entry.TraceID = id
		span, err := model.ParseSpanID("00f067aa0ba902b7")
		if err != nil {
			panic(err)
		}
		entry.SpanID = span
	}
	return entry
}

func spanAt(traceID, spanID, parent, service, name string, start time.Time, dur time.Duration, status model.SpanStatusCode) model.Span {
	tid, err := model.ParseTraceID(traceID)
	if err != nil {
		panic(err)
	}
	sid, err := model.ParseSpanID(spanID)
	if err != nil {
		panic(err)
	}
	span := model.Span{
		TraceID:    tid,
		SpanID:     sid,
		Name:       name,
		Service:    service,
		Kind:       model.SpanKindServer,
		StartTime:  start.UnixNano(),
		EndTime:    start.Add(dur).UnixNano(),
		StatusCode: status,
		Labels:     model.NewLabels("env", "prod"),
	}
	if parent != "" {
		pid, err := model.ParseSpanID(parent)
		if err != nil {
			panic(err)
		}
		span.ParentSpanID = pid
	}
	return span
}

func getQuery(t *testing.T, base string, values url.Values) queryResponse {
	t.Helper()
	resp := doJSON(t, http.MethodGet, base+"/v1/query?"+values.Encode(), nil)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/query status=%d body=%s", resp.StatusCode, readBody(t, resp))
	}
	var payload queryResponse
	decodeJSON(t, resp, &payload)
	return payload
}

func postQuery(t *testing.T, base string, body map[string]any) queryResponse {
	t.Helper()
	resp := doJSON(t, http.MethodPost, base+"/v1/query", body)
	defer closeBody(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/query status=%d body=%s", resp.StatusCode, readBody(t, resp))
	}
	var payload queryResponse
	decodeJSON(t, resp, &payload)
	return payload
}

func doJSON(t *testing.T, method, rawURL string, body any) *http.Response {
	t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, rawURL, reader)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	return resp
}

func decodeJSON(t *testing.T, resp *http.Response, dest any) {
	t.Helper()
	if err := json.NewDecoder(resp.Body).Decode(dest); err != nil {
		t.Fatalf("decode: %v", err)
	}
}

func readBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return string(data)
}

func closeBody(t *testing.T, resp *http.Response) {
	t.Helper()
	if resp != nil && resp.Body != nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
}
