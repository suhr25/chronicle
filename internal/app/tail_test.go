package app

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestLiveTailThroughAppIngest(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Ingest.FlushInterval = 10 * time.Millisecond
	cfg.Server.WriteTimeout = 50 * time.Millisecond

	store := NewStorage(cfg.Storage)
	httpServer := NewHTTPServer(cfg.Server, testLogger())
	ing := NewIngest(cfg.Ingest, store, httpServer, testLogger())
	live := NewTail(ing, httpServer, testLogger())

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	if err := store.Start(ctx); err != nil {
		t.Fatalf("storage Start: %v", err)
	}
	if err := ing.Start(ctx); err != nil {
		t.Fatalf("ingest Start: %v", err)
	}
	if err := live.Start(ctx); err != nil {
		t.Fatalf("tail Start: %v", err)
	}
	if err := httpServer.Start(ctx); err != nil {
		t.Fatalf("http Start: %v", err)
	}
	t.Cleanup(func() {
		_ = httpServer.Stop(context.Background())
		_ = live.Stop(context.Background())
		_ = ing.Stop(context.Background())
		_ = store.Stop(context.Background())
	})

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+httpServer.Addr()+"/v1/tail?target=logs", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /v1/tail: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d body=%s", resp.StatusCode, body)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if live.Broker() != nil && live.Broker().Stats().Subscribers == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	payload := []byte(`{"logs":[{"severity":"error","service":"checkout","body":"live-tail","labels":{"env":"prod"}}]}`)
	postReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+httpServer.Addr()+"/v1/logs", bytes.NewReader(payload))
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

	reader := bufio.NewReader(resp.Body)
	var event, data string
	readDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(readDeadline) {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read sse: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(line, "event: "):
			event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			data = strings.TrimPrefix(line, "data: ")
		case line == "" && event == "log" && data != "":
			var got struct {
				Body     string `json:"body"`
				Severity string `json:"severity"`
				Service  string `json:"service"`
			}
			if err := json.Unmarshal([]byte(data), &got); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if got.Body != "live-tail" || got.Severity != "error" || got.Service != "checkout" {
				t.Fatalf("payload = %+v", got)
			}
			return
		case line == "":
			event, data = "", ""
		}
	}
	t.Fatal("timed out waiting for live tail event")
}

func TestTailStopWithoutStart(t *testing.T) {
	t.Parallel()

	live := NewTail(nil, nil, nil)
	if err := live.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}
