package app

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"
)

func TestQueryAPIRoundTripThroughApp(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Ingest.FlushInterval = 10 * time.Millisecond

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
	if err := httpServer.Start(ctx); err != nil {
		t.Fatalf("http Start: %v", err)
	}
	t.Cleanup(func() {
		_ = httpServer.Stop(context.Background())
		_ = queryAPI.Stop(context.Background())
		_ = ing.Stop(context.Background())
		_ = store.Stop(context.Background())
	})

	base := "http://" + httpServer.Addr()
	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	postJSON(t, base+"/v1/logs", `{"logs":[{"severity":"error","service":"checkout","body":"payment timeout","labels":{"env":"prod"},"trace_id":"`+traceID+`","span_id":"00f067aa0ba902b7"}]}`)
	postJSON(t, base+"/v1/spans", `{"spans":[{"trace_id":"`+traceID+`","span_id":"00f067aa0ba902b7","service":"gateway","name":"POST /checkout","kind":"server","status":"ok"},{"trace_id":"`+traceID+`","span_id":"00f067aa0ba902b8","parent_span_id":"00f067aa0ba902b7","service":"checkout","name":"charge","kind":"client","status":"error"}]}`)

	queryResp := getJSON(t, base+"/v1/query?query="+`logs%20service=%22checkout%22`+"&start=1h")
	defer func() { _ = queryResp.Body.Close() }()
	if queryResp.StatusCode != http.StatusOK {
		t.Fatalf("query status=%d body=%s", queryResp.StatusCode, readAll(t, queryResp))
	}
	var queried struct {
		Target string `json:"target"`
		Logs   []struct {
			Body     string `json:"body"`
			Severity string `json:"severity"`
			TraceID  string `json:"trace_id"`
		} `json:"logs"`
		HasMore bool `json:"has_more"`
	}
	decodeResp(t, queryResp, &queried)
	if queried.Target != "logs" || len(queried.Logs) != 1 || queried.Logs[0].Body != "payment timeout" {
		t.Fatalf("query payload = %+v", queried)
	}
	if queried.Logs[0].Severity != "error" || queried.Logs[0].TraceID != traceID {
		t.Fatalf("log fields = %+v", queried.Logs[0])
	}

	traceResp := getJSON(t, base+"/v1/traces/"+traceID)
	defer func() { _ = traceResp.Body.Close() }()
	if traceResp.StatusCode != http.StatusOK {
		t.Fatalf("trace status=%d body=%s", traceResp.StatusCode, readAll(t, traceResp))
	}
	var waterfall struct {
		SpanCount int `json:"span_count"`
		Spans     []struct {
			Depth          int  `json:"depth"`
			OnCriticalPath bool `json:"on_critical_path"`
		} `json:"spans"`
	}
	decodeResp(t, traceResp, &waterfall)
	if waterfall.SpanCount != 2 || len(waterfall.Spans) != 2 {
		t.Fatalf("waterfall = %+v", waterfall)
	}

	svcResp := getJSON(t, base+"/v1/services?start=1h")
	defer func() { _ = svcResp.Body.Close() }()
	if svcResp.StatusCode != http.StatusOK {
		t.Fatalf("services status=%d body=%s", svcResp.StatusCode, readAll(t, svcResp))
	}
	var services struct {
		Services []struct {
			Service      string `json:"service"`
			RequestCount int    `json:"request_count"`
		} `json:"services"`
	}
	decodeResp(t, svcResp, &services)
	if len(services.Services) != 2 {
		t.Fatalf("services = %+v", services)
	}

	graphResp := getJSON(t, base+"/v1/services/graph?start=1h")
	defer func() { _ = graphResp.Body.Close() }()
	if graphResp.StatusCode != http.StatusOK {
		t.Fatalf("graph status=%d body=%s", graphResp.StatusCode, readAll(t, graphResp))
	}
	var graph struct {
		Nodes []map[string]any `json:"nodes"`
		Edges []struct {
			Source string `json:"source"`
			Target string `json:"target"`
		} `json:"edges"`
	}
	decodeResp(t, graphResp, &graph)
	if len(graph.Nodes) != 2 || len(graph.Edges) != 1 {
		t.Fatalf("graph = %+v", graph)
	}
	if graph.Edges[0].Source != "gateway" || graph.Edges[0].Target != "checkout" {
		t.Fatalf("edge = %+v", graph.Edges[0])
	}

	statsResp := getJSON(t, base+"/v1/stats")
	defer func() { _ = statsResp.Body.Close() }()
	if statsResp.StatusCode != http.StatusOK {
		t.Fatalf("stats status=%d body=%s", statsResp.StatusCode, readAll(t, statsResp))
	}
	var stats struct {
		Storage struct {
			LogCount  int64 `json:"log_count"`
			SpanCount int64 `json:"span_count"`
		} `json:"storage"`
		Ingest struct {
			AcceptedLogs  int64 `json:"accepted_logs"`
			AcceptedSpans int64 `json:"accepted_spans"`
		} `json:"ingest"`
	}
	decodeResp(t, statsResp, &stats)
	if stats.Storage.LogCount < 1 || stats.Storage.SpanCount < 2 {
		t.Fatalf("storage stats = %+v", stats.Storage)
	}
	if stats.Ingest.AcceptedLogs < 1 || stats.Ingest.AcceptedSpans < 2 {
		t.Fatalf("ingest stats = %+v", stats.Ingest)
	}

	optReq, err := http.NewRequestWithContext(context.Background(), http.MethodOptions, base+"/v1/query", nil)
	if err != nil {
		t.Fatalf("OPTIONS request: %v", err)
	}
	optReq.Header.Set("Origin", "http://localhost:3000")
	optResp, err := http.DefaultClient.Do(optReq)
	if err != nil {
		t.Fatalf("OPTIONS: %v", err)
	}
	_ = optResp.Body.Close()
	if optResp.StatusCode != http.StatusNoContent {
		t.Fatalf("OPTIONS status = %d", optResp.StatusCode)
	}
	if optResp.Header.Get("Access-Control-Allow-Origin") == "" {
		t.Fatal("missing CORS header")
	}
}

func TestQueryStopWithoutStart(t *testing.T) {
	t.Parallel()

	q := NewQuery(nil, nil, nil, nil)
	if err := q.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func postJSON(t *testing.T, rawURL, body string) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, rawURL, bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", rawURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted {
		data, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST %s status=%d body=%s", rawURL, resp.StatusCode, data)
	}
}

func getJSON(t *testing.T, rawURL string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, rawURL, nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", rawURL, err)
	}
	return resp
}

func decodeResp(t *testing.T, resp *http.Response, dest any) {
	t.Helper()
	if err := json.NewDecoder(resp.Body).Decode(dest); err != nil {
		t.Fatalf("decode: %v", err)
	}
}

func readAll(t *testing.T, resp *http.Response) string {
	t.Helper()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(data)
}
