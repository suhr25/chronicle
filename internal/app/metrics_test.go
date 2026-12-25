package app

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestMetricsHealthAndScrapeThroughApp(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Ingest.FlushInterval = 10 * time.Millisecond

	store := NewStorage(cfg.Storage)
	httpServer := NewHTTPServer(cfg.Server, testLogger())
	ing := NewIngest(cfg.Ingest, store, httpServer, testLogger())
	live := NewTail(ing, httpServer, testLogger())
	alerts := NewAlert(cfg.Storage, store, httpServer, testLogger())
	obs := NewMetrics(store, ing, live, alerts, httpServer, testLogger())

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	for _, start := range []struct {
		name string
		fn   func(context.Context) error
	}{
		{"storage", store.Start},
		{"ingest", ing.Start},
		{"tail", live.Start},
		{"alert", alerts.Start},
		{"metrics", obs.Start},
		{"http", httpServer.Start},
	} {
		if err := start.fn(ctx); err != nil {
			t.Fatalf("%s Start: %v", start.name, err)
		}
	}
	t.Cleanup(func() {
		_ = httpServer.Stop(context.Background())
		_ = obs.Stop(context.Background())
		_ = alerts.Stop(context.Background())
		_ = live.Stop(context.Background())
		_ = ing.Stop(context.Background())
		_ = store.Stop(context.Background())
	})

	base := "http://" + httpServer.Addr()

	health := getJSONMap(ctx, t, base+"/healthz")
	if health["status"] != "ok" {
		t.Fatalf("healthz = %v", health)
	}
	if _, ok := health["uptime_seconds"]; !ok {
		t.Fatalf("healthz missing uptime_seconds: %v", health)
	}

	readyResp, readyBody := getRaw(ctx, t, base+"/readyz")
	if readyResp != http.StatusOK {
		t.Fatalf("readyz status = %d body=%s", readyResp, readyBody)
	}
	var ready struct {
		Status string         `json:"status"`
		Checks map[string]any `json:"checks"`
	}
	if err := json.Unmarshal(readyBody, &ready); err != nil {
		t.Fatalf("readyz json: %v", err)
	}
	if ready.Status != "ready" {
		t.Fatalf("readyz = %+v", ready)
	}
	for _, name := range []string{"storage", "ingest", "tail", "alert"} {
		if _, ok := ready.Checks[name]; !ok {
			t.Fatalf("readyz missing check %s: %+v", name, ready.Checks)
		}
	}

	payload := []byte(`{"logs":[{"severity":"info","service":"api","body":"metrics scrape"}]}`)
	postReq, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/logs", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("ingest request: %v", err)
	}
	postReq.Header.Set("Content-Type", "application/json")
	postResp, err := http.DefaultClient.Do(postReq)
	if err != nil {
		t.Fatalf("POST /v1/logs: %v", err)
	}
	_ = postResp.Body.Close()
	if postResp.StatusCode != http.StatusAccepted {
		t.Fatalf("ingest status = %d", postResp.StatusCode)
	}

	metricsReq, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/metrics", nil)
	if err != nil {
		t.Fatalf("metrics request: %v", err)
	}
	metricsResp, err := http.DefaultClient.Do(metricsReq)
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = metricsResp.Body.Close() }()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d", metricsResp.StatusCode)
	}
	if got := metricsResp.Header.Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("metrics content-type = %q", got)
	}
	body, err := io.ReadAll(metricsResp.Body)
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	text := string(body)
	for _, want := range []string{
		"chronicle_storage_blocks_total",
		"chronicle_storage_wal_bytes",
		"chronicle_ingest_logs_accepted_total",
		"chronicle_tail_subscribers_active",
		"chronicle_alert_rules_total",
		"chronicle_http_requests_total",
		"chronicle_http_request_duration_seconds_bucket",
		"chronicle_process_uptime_seconds",
		"go_goroutines",
		`route="/v1/logs"`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("metrics missing %q\n%s", want, text)
		}
	}

	pprofReq, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/debug/pprof/", nil)
	if err != nil {
		t.Fatalf("pprof request: %v", err)
	}
	pprofResp, err := http.DefaultClient.Do(pprofReq)
	if err != nil {
		t.Fatalf("GET /debug/pprof/: %v", err)
	}
	_ = pprofResp.Body.Close()
	if pprofResp.StatusCode != http.StatusNotFound {
		t.Fatalf("pprof disabled status = %d, want 404", pprofResp.StatusCode)
	}
}

func TestReadyzFailsWhenChecksFailAndDuringDrain(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	httpServer := NewHTTPServer(cfg.Server, testLogger())
	obs := NewMetrics(nil, nil, nil, nil, httpServer, testLogger())
	if err := obs.Start(context.Background()); err != nil {
		t.Fatalf("metrics Start: %v", err)
	}

	rec := serveHandler(httpServer, "/readyz")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz status = %d body=%s", rec.Code, rec.Body.String())
	}
	var payload struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("json: %v", err)
	}
	if payload.Status != "not_ready" {
		t.Fatalf("status = %q", payload.Status)
	}

	httpServer.Health().SetDraining(true)
	drain := serveHandler(httpServer, "/readyz")
	if drain.Code != http.StatusServiceUnavailable {
		t.Fatalf("drain status = %d", drain.Code)
	}
	live := serveHandler(httpServer, "/healthz")
	if live.Code != http.StatusOK {
		t.Fatalf("healthz during drain = %d", live.Code)
	}
}

func TestPprofEnabledThroughApp(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Server.EnablePprof = true
	httpServer := NewHTTPServer(cfg.Server, testLogger())

	rec := serveHandler(httpServer, "/debug/pprof/")
	if rec.Code != http.StatusOK {
		t.Fatalf("pprof status = %d body=%s", rec.Code, rec.Body.String())
	}
	heap := serveHandler(httpServer, "/debug/pprof/heap")
	if heap.Code != http.StatusOK {
		t.Fatalf("heap status = %d", heap.Code)
	}
}

func TestHTTPMetricsNormalizeTraceRoute(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Storage.DataDir = t.TempDir()
	store := NewStorage(cfg.Storage)
	httpServer := NewHTTPServer(cfg.Server, testLogger())
	ing := NewIngest(cfg.Ingest, store, httpServer, testLogger())
	queryAPI := NewQuery(store, ing, httpServer, testLogger())

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := store.Start(ctx); err != nil {
		t.Fatalf("storage Start: %v", err)
	}
	if err := ing.Start(ctx); err != nil {
		t.Fatalf("ingest Start: %v", err)
	}
	if err := queryAPI.Start(ctx); err != nil {
		t.Fatalf("query Start: %v", err)
	}
	t.Cleanup(func() {
		_ = queryAPI.Stop(context.Background())
		_ = ing.Stop(context.Background())
		_ = store.Stop(context.Background())
	})

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/v1/traces/abc123def", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	rec := serveHandlerRequest(httpServer, req)
	if rec.Code == 0 {
		t.Fatal("expected a response")
	}

	metricsRec := serveHandler(httpServer, "/metrics")
	text := metricsRec.Body.String()
	if strings.Contains(text, "abc123def") {
		t.Fatalf("trace id leaked into metrics:\n%s", text)
	}
	if !strings.Contains(text, `route="/v1/traces/{trace_id}"`) {
		t.Fatalf("normalized trace route missing:\n%s", text)
	}
}

func getJSONMap(ctx context.Context, t *testing.T, url string) map[string]any {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("request %s: %v", url, err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET %s status=%d body=%s", url, resp.StatusCode, body)
	}
	var payload map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
	return payload
}

func getRaw(ctx context.Context, t *testing.T, url string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("request %s: %v", url, err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	return resp.StatusCode, body
}

func serveHandler(s *HTTPServer, path string) *responseCapture {
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, path, nil)
	return serveHandlerRequest(s, req)
}

func serveHandlerRequest(s *HTTPServer, req *http.Request) *responseCapture {
	rec := newResponseCapture()
	s.Handler().ServeHTTP(rec, req)
	return rec
}

type responseCapture struct {
	Code      int
	headerMap http.Header
	Body      *bytes.Buffer
}

func newResponseCapture() *responseCapture {
	return &responseCapture{headerMap: make(http.Header), Body: &bytes.Buffer{}}
}

func (r *responseCapture) Header() http.Header { return r.headerMap }

func (r *responseCapture) Write(b []byte) (int, error) {
	if r.Code == 0 {
		r.Code = http.StatusOK
	}
	return r.Body.Write(b)
}

func (r *responseCapture) WriteHeader(status int) {
	if r.Code == 0 {
		r.Code = status
	}
}

func (r *responseCapture) Flush() {}
