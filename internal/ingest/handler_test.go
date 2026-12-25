package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
)

func TestHTTPLogJSONAndNDJSON(t *testing.T) {
	t.Parallel()

	ing, writer := startTestIngester(t, Config{FlushInterval: 10 * time.Millisecond})
	srv := httptest.NewServer(ing.Handler())
	t.Cleanup(srv.Close)

	jsonBody := `{"logs":[{"timestamp":1700000000000000001,"severity":"info","service":"checkout","body":"json-batch","labels":{"env":"prod"},"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7"}]}`
	resp := post(t, srv.URL+"/v1/logs", "application/json", "", []byte(jsonBody))
	assertAccepted(t, resp)
	_ = resp.Body.Close()

	ndjson := "{\"severity\":\"warn\",\"service\":\"checkout\",\"body\":\"ndjson-line\"}\n"
	resp = post(t, srv.URL+"/v1/logs", "application/x-ndjson", "", []byte(ndjson))
	assertAccepted(t, resp)
	_ = resp.Body.Close()

	writer.mu.Lock()
	defer writer.mu.Unlock()
	if len(writer.logs) != 2 {
		t.Fatalf("stored logs = %d, want 2", len(writer.logs))
	}
	if writer.logs[0].Body != "json-batch" || writer.logs[1].Body != "ndjson-line" {
		t.Fatalf("bodies = %q %q", writer.logs[0].Body, writer.logs[1].Body)
	}
}

func TestHTTPSpanBatch(t *testing.T) {
	t.Parallel()

	ing, writer := startTestIngester(t, Config{FlushInterval: 10 * time.Millisecond})
	srv := httptest.NewServer(ing.Handler())
	t.Cleanup(srv.Close)

	body := `{"spans":[{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","parent_span_id":"00f067aa0ba902b8","service":"checkout","name":"GET /pay","kind":"server","start_time":1700000000000000000,"end_time":1700000000000000500,"status":{"code":"ok","message":"done"},"labels":{"env":"prod"},"events":[{"name":"cache","timestamp":1700000000000000100}]}]}`
	resp := post(t, srv.URL+"/v1/spans", "application/json", "", []byte(body))
	assertAccepted(t, resp)
	_ = resp.Body.Close()

	writer.mu.Lock()
	defer writer.mu.Unlock()
	if len(writer.spans) != 1 {
		t.Fatalf("stored spans = %d, want 1", len(writer.spans))
	}
	if writer.spans[0].Name != "GET /pay" || writer.spans[0].StatusMessage != "done" {
		t.Fatalf("span = %+v", writer.spans[0])
	}
}

func TestHTTPGzipAndZstdBodies(t *testing.T) {
	t.Parallel()

	ing, writer := startTestIngester(t, Config{FlushInterval: 10 * time.Millisecond})
	srv := httptest.NewServer(ing.Handler())
	t.Cleanup(srv.Close)

	payload := []byte(`{"logs":[{"severity":"info","service":"checkout","body":"compressed"}]}`)

	resp := post(t, srv.URL+"/v1/logs", "application/json", "gzip", gzipBytes(t, payload))
	assertAccepted(t, resp)
	_ = resp.Body.Close()

	resp = post(t, srv.URL+"/v1/logs", "application/json", "zstd", zstdBytes(t, payload))
	assertAccepted(t, resp)
	_ = resp.Body.Close()

	writer.mu.Lock()
	defer writer.mu.Unlock()
	if len(writer.logs) != 2 {
		t.Fatalf("stored logs = %d, want 2", len(writer.logs))
	}
}

func TestHTTPOversizedAndZipBombRejected(t *testing.T) {
	t.Parallel()

	ing, _ := startTestIngester(t, Config{MaxBodyBytes: 256, FlushInterval: 10 * time.Millisecond})
	srv := httptest.NewServer(ing.Handler())
	t.Cleanup(srv.Close)

	big := bytes.Repeat([]byte("a"), 512)
	resp := post(t, srv.URL+"/v1/logs", "application/json", "", big)
	assertStatus(t, resp, http.StatusRequestEntityTooLarge)
	_ = resp.Body.Close()

	bomb := gzipBytes(t, bytes.Repeat([]byte("0"), 4096))
	resp = post(t, srv.URL+"/v1/logs", "application/json", "gzip", bomb)
	assertStatus(t, resp, http.StatusRequestEntityTooLarge)
	_ = resp.Body.Close()
}

func TestHTTPMalformedAndUnsupportedEncoding(t *testing.T) {
	t.Parallel()

	ing, _ := startTestIngester(t, Config{FlushInterval: 10 * time.Millisecond})
	srv := httptest.NewServer(ing.Handler())
	t.Cleanup(srv.Close)

	resp := post(t, srv.URL+"/v1/logs", "application/json", "", []byte(`{"logs":[{"service":""}]}`))
	assertStatus(t, resp, http.StatusBadRequest)
	_ = resp.Body.Close()

	resp = post(t, srv.URL+"/v1/logs", "application/json", "", []byte(`not-json`))
	assertStatus(t, resp, http.StatusBadRequest)
	_ = resp.Body.Close()

	resp = post(t, srv.URL+"/v1/spans", "application/json", "", []byte(`{"spans":[{"trace_id":"nope","span_id":"00f067aa0ba902b7","service":"api","name":"x","start_time":2,"end_time":1}]}`))
	assertStatus(t, resp, http.StatusBadRequest)
	_ = resp.Body.Close()

	resp = post(t, srv.URL+"/v1/logs", "application/json", "br", []byte(`{"logs":[]}`))
	assertStatus(t, resp, http.StatusUnsupportedMediaType)
	_ = resp.Body.Close()
}

func TestHTTPRateLimitAndBackpressure(t *testing.T) {
	t.Parallel()

	ing, _ := startTestIngester(t, Config{
		RateLimitPerSec: 1,
		RateLimitBurst:  1,
		FlushInterval:   10 * time.Millisecond,
	})
	srv := httptest.NewServer(ing.Handler())
	t.Cleanup(srv.Close)

	body := []byte(`{"logs":[{"severity":"info","service":"checkout","body":"one"}]}`)
	resp := post(t, srv.URL+"/v1/logs", "application/json", "", body)
	assertAccepted(t, resp)
	_ = resp.Body.Close()

	resp = post(t, srv.URL+"/v1/logs", "application/json", "", body)
	assertStatus(t, resp, http.StatusTooManyRequests)
	if resp.Header.Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header")
	}
	_ = resp.Body.Close()

	block := newBlockingWriter()
	blocked, err := New(Config{QueueCapacity: 1, MaxBatchSize: 1, FlushInterval: time.Hour, Workers: 1}, block)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	blocked.Start()
	blockSrv := httptest.NewServer(blocked.Handler())
	t.Cleanup(func() {
		block.release()
		blockSrv.Close()
		_ = blocked.Close(context.Background())
	})

	started := make(chan struct{})
	go func() {
		close(started)
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, blockSrv.URL+"/v1/logs", bytes.NewReader(body))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		firstResp, doErr := http.DefaultClient.Do(req)
		if doErr == nil {
			_ = firstResp.Body.Close()
		}
	}()
	<-started
	block.waitUntilEntered(t)

	resp = post(t, blockSrv.URL+"/v1/logs", "application/json", "", body)
	assertStatus(t, resp, http.StatusTooManyRequests)
	if resp.Header.Get("Retry-After") == "" {
		t.Fatal("expected Retry-After on backpressure")
	}
	_ = resp.Body.Close()
	if blocked.Stats().Backpressure == 0 {
		t.Fatal("expected backpressure counter")
	}
	block.release()
}

func TestHTTPShutdownReturnsUnavailable(t *testing.T) {
	t.Parallel()

	ing, _ := startTestIngester(t, Config{FlushInterval: 10 * time.Millisecond})
	if err := ing.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader([]byte(`{"logs":[]}`)))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	ing.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}

func TestEndToEndWriteQueryAgainstStorage(t *testing.T) {
	t.Parallel()

	eng := openStorage(t)
	ing, err := New(Config{FlushInterval: 10 * time.Millisecond}, eng)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ing.Start()
	t.Cleanup(func() { _ = ing.Close(context.Background()) })

	srv := httptest.NewServer(ing.Handler())
	t.Cleanup(srv.Close)

	logBody := `{"logs":[{"timestamp":1700000000000000100,"severity":"error","service":"checkout","body":"payment timeout","labels":{"env":"prod"}}]}`
	resp := post(t, srv.URL+"/v1/logs", "application/json", "", []byte(logBody))
	assertAccepted(t, resp)
	_ = resp.Body.Close()

	spanBody := `{"spans":[{"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","service":"checkout","name":"charge","kind":"client","start_time":1700000000000000100,"end_time":1700000000000000200,"status":"error"}]}`
	resp = post(t, srv.URL+"/v1/spans", "application/json", "", []byte(spanBody))
	assertAccepted(t, resp)
	_ = resp.Body.Close()

	logs, err := eng.QueryLogs(context.Background(), storage.LogQuery{Service: "checkout", MessageContains: "timeout"})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 1 || logs[0].Body != "payment timeout" {
		t.Fatalf("QueryLogs = %+v", logs)
	}

	trace, err := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("ParseTraceID: %v", err)
	}
	spans, err := eng.GetTrace(context.Background(), trace)
	if err != nil {
		t.Fatalf("GetTrace: %v", err)
	}
	if len(spans) != 1 || spans[0].Name != "charge" {
		t.Fatalf("GetTrace = %+v", spans)
	}

	stats := ing.Stats()
	if stats.AcceptedLogs != 1 || stats.AcceptedSpans != 1 || stats.BytesIngested == 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestGracefulDrainOnClose(t *testing.T) {
	t.Parallel()

	eng := openStorage(t)
	ing, err := New(Config{FlushInterval: time.Hour, MaxBatchSize: 100, Workers: 1}, eng)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ing.Start()

	srv := httptest.NewServer(ing.Handler())
	body := []byte(`{"logs":[{"severity":"info","service":"checkout","body":"drain-me"}]}`)

	done := make(chan error, 1)
	go func() {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/v1/logs", bytes.NewReader(body))
		if reqErr != nil {
			done <- reqErr
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, postErr := http.DefaultClient.Do(req)
		if postErr != nil {
			done <- postErr
			return
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusAccepted {
			done <- fmt.Errorf("status %d", resp.StatusCode)
			return
		}
		var payload acceptResponse
		if decodeErr := json.NewDecoder(resp.Body).Decode(&payload); decodeErr != nil {
			done <- decodeErr
			return
		}
		if payload.Accepted != 1 {
			done <- fmt.Errorf("accepted %d", payload.Accepted)
			return
		}
		done <- nil
	}()

	deadline := time.Now().Add(2 * time.Second)
	for ing.queuedRecords.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("request was not queued before close")
		}
		time.Sleep(5 * time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err = ing.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	srv.Close()

	select {
	case drainErr := <-done:
		if drainErr != nil {
			t.Fatalf("drain request failed: %v", drainErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("drain request did not complete")
	}

	logs, err := eng.QueryLogs(context.Background(), storage.LogQuery{MessageContains: "drain-me"})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 1 {
		t.Fatalf("drained logs = %d, want 1", len(logs))
	}
}

func TestConcurrentIngestRace(t *testing.T) {
	ing, writer := startTestIngester(t, Config{QueueCapacity: 10000, FlushInterval: 5 * time.Millisecond, Workers: 4})
	srv := httptest.NewServer(ing.Handler())
	t.Cleanup(srv.Close)

	const workers = 8
	const perWorker = 20
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			body := []byte(`{"logs":[{"severity":"info","service":"checkout","body":"concurrent"}]}`)
			for j := 0; j < perWorker; j++ {
				req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/v1/logs", bytes.NewReader(body))
				if err != nil {
					t.Errorf("request: %v", err)
					return
				}
				req.Header.Set("Content-Type", "application/json")
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Errorf("POST: %v", err)
					return
				}
				if resp.StatusCode != http.StatusAccepted {
					t.Errorf("status = %d, want 202", resp.StatusCode)
				}
				_ = resp.Body.Close()
			}
		}()
	}
	wg.Wait()

	writer.mu.Lock()
	defer writer.mu.Unlock()
	if len(writer.logs) != workers*perWorker {
		t.Fatalf("stored logs = %d, want %d", len(writer.logs), workers*perWorker)
	}
}

type memoryWriter struct {
	mu    sync.Mutex
	logs  []model.LogEntry
	spans []model.Span
}

func (m *memoryWriter) AppendLogs(_ context.Context, entries []model.LogEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, entry := range entries {
		m.logs = append(m.logs, entry.Clone())
	}
	return nil
}

func (m *memoryWriter) AppendSpans(_ context.Context, spans []model.Span) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, span := range spans {
		m.spans = append(m.spans, span.Clone())
	}
	return nil
}

type blockingWriter struct {
	entered   chan struct{}
	releaseCh chan struct{}
	once      sync.Once
}

func newBlockingWriter() *blockingWriter {
	return &blockingWriter{
		entered:   make(chan struct{}),
		releaseCh: make(chan struct{}),
	}
}

func (b *blockingWriter) AppendLogs(ctx context.Context, _ []model.LogEntry) error {
	b.once.Do(func() { close(b.entered) })
	select {
	case <-b.releaseCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *blockingWriter) AppendSpans(context.Context, []model.Span) error { return nil }

func (b *blockingWriter) waitUntilEntered(t *testing.T) {
	t.Helper()
	select {
	case <-b.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not receive a batch")
	}
}

func (b *blockingWriter) release() {
	select {
	case <-b.releaseCh:
	default:
		close(b.releaseCh)
	}
}

func startTestIngester(t *testing.T, cfg Config) (*Ingester, *memoryWriter) {
	t.Helper()
	writer := &memoryWriter{}
	if cfg.FlushInterval == 0 {
		cfg.FlushInterval = 10 * time.Millisecond
	}
	ing, err := New(cfg, writer)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ing.Start()
	t.Cleanup(func() { _ = ing.Close(context.Background()) })
	return ing, writer
}

func openStorage(t *testing.T) *storage.Engine {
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
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	return eng
}

func post(t *testing.T, url, contentType, encoding string, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func assertAccepted(t *testing.T, resp *http.Response) {
	t.Helper()
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 202; body=%s", resp.StatusCode, body)
	}
	var payload acceptResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.Accepted != 1 {
		t.Fatalf("accepted = %d, want 1", payload.Accepted)
	}
}

func assertStatus(t *testing.T, resp *http.Response, want int) {
	t.Helper()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != want {
		t.Fatalf("status = %d, want %d; body=%s", resp.StatusCode, want, body)
	}
	var payload errorResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("error body is not JSON: %v (%s)", err, body)
	}
	if payload.Error == "" {
		t.Fatalf("empty error message: %s", body)
	}
}

func gzipBytes(t *testing.T, src []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(src); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func zstdBytes(t *testing.T, src []byte) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	defer func() { _ = enc.Close() }()
	return enc.EncodeAll(src, nil)
}
