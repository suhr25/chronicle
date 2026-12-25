package app

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/storage"
)

func TestIngestComponentMountsRoutesAndDrains(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Ingest.FlushInterval = 10 * time.Millisecond

	store := NewStorage(cfg.Storage)
	httpServer := NewHTTPServer(cfg.Server, testLogger())
	ing := NewIngest(cfg.Ingest, store, httpServer, testLogger())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := store.Start(ctx); err != nil {
		t.Fatalf("storage Start: %v", err)
	}
	if err := ing.Start(ctx); err != nil {
		t.Fatalf("ingest Start: %v", err)
	}
	if err := httpServer.Start(ctx); err != nil {
		t.Fatalf("http Start: %v", err)
	}
	t.Cleanup(func() {
		_ = httpServer.Stop(context.Background())
		_ = ing.Stop(context.Background())
		_ = store.Stop(context.Background())
	})

	payload := []byte(`{"logs":[{"severity":"info","service":"checkout","body":"via-app"}]}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+httpServer.Addr()+"/v1/logs", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/logs: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d body=%s", resp.StatusCode, body)
	}
	var accepted struct {
		Accepted int `json:"accepted"`
	}
	if err = json.NewDecoder(resp.Body).Decode(&accepted); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if accepted.Accepted != 1 {
		t.Fatalf("accepted = %d, want 1", accepted.Accepted)
	}

	if err = httpServer.Stop(ctx); err != nil {
		t.Fatalf("http Stop: %v", err)
	}
	if err = ing.Stop(ctx); err != nil {
		t.Fatalf("ingest Stop: %v", err)
	}

	logs, err := store.Engine().QueryLogs(ctx, storage.LogQuery{MessageContains: "via-app"})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != 1 || logs[0].Body != "via-app" {
		t.Fatalf("logs = %+v", logs)
	}
}

func TestIngestStopWithoutStart(t *testing.T) {
	t.Parallel()

	ing := NewIngest(testConfig().Ingest, nil, nil, nil)
	if err := ing.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}
