package metrics

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRegistryExpositionFormat(t *testing.T) {
	t.Parallel()

	reg := NewRegistry()
	reg.Counter("chronicle_http_requests_total", "Total HTTP requests.", Labels{
		"method": "GET",
		"route":  "/healthz",
		"status": "200",
	}, 2)
	reg.Gauge("chronicle_http_requests_in_flight", "In-flight HTTP requests.", nil, 1)
	reg.Histogram("chronicle_http_request_duration_seconds", "HTTP request duration in seconds.", Labels{
		"method": "GET",
		"route":  "/healthz",
	}, 0.02)
	reg.Counter("escape_total", "Label escaping.", Labels{
		"path": "a\"b\\c\nd",
	}, 1)

	var buf strings.Builder
	if err := reg.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := buf.String()

	for _, want := range []string{
		"# HELP chronicle_http_requests_total Total HTTP requests.",
		"# TYPE chronicle_http_requests_total counter",
		`chronicle_http_requests_total{method="GET",route="/healthz",status="200"} 2`,
		"# TYPE chronicle_http_requests_in_flight gauge",
		"chronicle_http_requests_in_flight 1",
		"# TYPE chronicle_http_request_duration_seconds histogram",
		`chronicle_http_request_duration_seconds_bucket{le="0.025",method="GET",route="/healthz"} 1`,
		`chronicle_http_request_duration_seconds_bucket{le="+Inf",method="GET",route="/healthz"} 1`,
		`chronicle_http_request_duration_seconds_count{method="GET",route="/healthz"} 1`,
		`escape_total{path="a\"b\\c\nd"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("exposition missing %q\n%s", want, out)
		}
	}

	if !strings.Contains(out, "chronicle_http_request_duration_seconds_sum{") {
		t.Fatalf("missing histogram sum\n%s", out)
	}

	// Families must be emitted in deterministic name order.
	reqIdx := strings.Index(out, "# TYPE chronicle_http_request_duration_seconds")
	inFlightIdx := strings.Index(out, "# TYPE chronicle_http_requests_in_flight")
	totalIdx := strings.Index(out, "# TYPE chronicle_http_requests_total")
	if reqIdx < 0 || inFlightIdx < 0 || totalIdx < 0 || reqIdx > inFlightIdx || inFlightIdx > totalIdx {
		t.Fatalf("metric families are not sorted:\n%s", out)
	}
}

func TestRegistryHandlerContentType(t *testing.T) {
	t.Parallel()

	reg := NewRegistry()
	reg.Gauge("go_goroutines", "Number of goroutines that currently exist.", nil, 3)
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != ContentType {
		t.Fatalf("Content-Type = %q, want %q", got, ContentType)
	}
}

func TestInstrumentRecordsNormalizedRoutes(t *testing.T) {
	t.Parallel()

	reg := NewRegistry()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/traces/{trace_id}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("GET /v1/alerts/rules/{id}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	handler := reg.Instrument(mux)

	traceReq := httptest.NewRequest(http.MethodGet, "/v1/traces/abc123", nil)
	traceRec := httptest.NewRecorder()
	handler.ServeHTTP(traceRec, traceReq)

	ruleReq := httptest.NewRequest(http.MethodGet, "/v1/alerts/rules/rule-9", nil)
	ruleRec := httptest.NewRecorder()
	handler.ServeHTTP(ruleRec, ruleReq)

	var buf strings.Builder
	if err := reg.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := buf.String()
	if strings.Contains(out, "abc123") || strings.Contains(out, "rule-9") {
		t.Fatalf("dynamic path leaked into metrics:\n%s", out)
	}
	if !strings.Contains(out, `route="/v1/traces/{trace_id}"`) {
		t.Fatalf("missing normalized trace route:\n%s", out)
	}
	if !strings.Contains(out, `route="/v1/alerts/rules/{id}"`) {
		t.Fatalf("missing normalized alert route:\n%s", out)
	}
	if !strings.Contains(out, `chronicle_http_requests_total{method="GET",route="/v1/traces/{trace_id}",status="200"} 1`) {
		t.Fatalf("missing request counter:\n%s", out)
	}
}

func TestNormalizeRoute(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"/v1/traces/deadbeef":           "/v1/traces/{trace_id}",
		"/v1/traces":                    "/v1/traces",
		"/v1/alerts/rules/xyz":          "/v1/alerts/rules/{id}",
		"/v1/alerts/rules/xyz/evaluate": "/v1/alerts/rules/{id}/evaluate",
		"/v1/alerts/rules":              "/v1/alerts/rules",
		"/healthz":                      "/healthz",
		"/v1/query":                     "/v1/query",
	}
	for in, want := range cases {
		if got := NormalizeRoute(in); got != want {
			t.Fatalf("NormalizeRoute(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestInstrumentPreservesFlusher(t *testing.T) {
	t.Parallel()

	reg := NewRegistry()
	handler := reg.Instrument(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("wrapped writer does not implement http.Flusher")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("event: ping\ndata: 1\n\n"))
		flusher.Flush()
	}))

	req := httptest.NewRequest(http.MethodGet, "/v1/tail", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "event: ping") {
		t.Fatalf("body = %q", rec.Body.String())
	}
}

func TestInstrumentPreservesHijacker(t *testing.T) {
	t.Parallel()

	reg := NewRegistry()
	handler := reg.Instrument(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("wrapped writer does not implement http.Hijacker")
			http.Error(w, "no hijack", http.StatusInternalServerError)
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			t.Errorf("Hijack: %v", err)
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: test\r\nConnection: Upgrade\r\n\r\n")
		_ = rw.Flush()
	}))

	server := httptest.NewServer(handler)
	defer server.Close()

	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, writeErr := io.WriteString(conn, "GET /v1/tail/ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"); writeErr != nil {
		t.Fatalf("write: %v", writeErr)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	reader := bufio.NewReader(conn)
	status, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read status: %v", err)
	}
	if !strings.Contains(status, "101") {
		t.Fatalf("status line = %q", status)
	}
}

func TestInstrumentUnwrapSupportsResponseController(t *testing.T) {
	t.Parallel()

	reg := NewRegistry()
	var sawDeadline bool
	handler := reg.Instrument(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		rc := http.NewResponseController(w)
		if err := rc.SetWriteDeadline(time.Time{}); err != nil {
			t.Errorf("SetWriteDeadline: %v", err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder(), saw: &sawDeadline}
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d", rec.Code)
	}
	if !sawDeadline {
		t.Fatal("ResponseController did not reach the underlying writer")
	}
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	saw *bool
}

func (d *deadlineRecorder) SetWriteDeadline(time.Time) error {
	*d.saw = true
	return nil
}

func TestRegistryConcurrentUpdates(t *testing.T) {
	t.Parallel()

	reg := NewRegistry()
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				reg.Counter("race_total", "race", Labels{"worker": "a"}, 1)
				reg.AddGauge("race_gauge", "race", nil, 1)
				reg.Histogram("race_seconds", "race", nil, 0.01)
			}
		}()
	}
	wg.Wait()

	var buf strings.Builder
	if err := reg.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	if !strings.Contains(buf.String(), `race_total{worker="a"} 1600`) {
		t.Fatalf("counter = \n%s", buf.String())
	}
}
