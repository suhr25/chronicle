package app

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestEmbeddedUIMountedOnHTTPServer(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	server := NewHTTPServer(cfg.Server, testLogger())

	index := serveHandler(server, "/")
	if index.Code != http.StatusOK {
		t.Fatalf("GET / status = %d body=%s", index.Code, index.Body.String())
	}
	if got := index.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Fatalf("GET / content-type = %q", got)
	}
	if !strings.Contains(index.Body.String(), "Chronicle") {
		t.Fatal("GET / missing Chronicle UI markup")
	}

	js := serveHandler(server, "/static/app.js")
	if js.Code != http.StatusOK {
		t.Fatalf("GET /static/app.js status = %d", js.Code)
	}
	if got := js.Header().Get("Content-Type"); got != "text/javascript; charset=utf-8" {
		t.Fatalf("app.js content-type = %q", got)
	}

	css := serveHandler(server, "/static/styles.css")
	if css.Code != http.StatusOK {
		t.Fatalf("GET /static/styles.css status = %d", css.Code)
	}
	if got := css.Header().Get("Content-Type"); got != "text/css; charset=utf-8" {
		t.Fatalf("styles.css content-type = %q", got)
	}

	spa := serveHandler(server, "/ui/traces")
	if spa.Code != http.StatusOK {
		t.Fatalf("GET /ui/traces status = %d", spa.Code)
	}
	if !strings.Contains(spa.Body.String(), "Trace Waterfall") {
		t.Fatal("SPA fallback missing dashboard markup")
	}

	missing := serveHandler(server, "/v1/does-not-exist")
	if missing.Code != http.StatusNotFound {
		t.Fatalf("GET /v1/does-not-exist status = %d body=%s", missing.Code, missing.Body.String())
	}
	if strings.Contains(missing.Body.String(), "<html") || strings.Contains(missing.Body.String(), "Log Explorer") {
		t.Fatalf("API path returned UI markup: %s", missing.Body.String())
	}

	health := serveHandler(server, "/healthz")
	if health.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d", health.Code)
	}
	metrics := serveHandler(server, "/metrics")
	if metrics.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d", metrics.Code)
	}
	pprof := serveHandler(server, "/debug/pprof/")
	if pprof.Code != http.StatusNotFound {
		t.Fatalf("GET /debug/pprof/ status = %d, want 404", pprof.Code)
	}
}

func TestEmbeddedUIDoesNotShadowQueryAPI(t *testing.T) {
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

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/v1/stats", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	rec := serveHandlerRequest(httpServer, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/stats status = %d body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"storage"`) {
		t.Fatalf("stats body = %s", rec.Body.String())
	}

	ui := serveHandler(httpServer, "/")
	if ui.Code != http.StatusOK {
		t.Fatalf("GET / status = %d", ui.Code)
	}
	body, err := io.ReadAll(ui.Body)
	if err != nil {
		t.Fatalf("read ui: %v", err)
	}
	if !strings.Contains(string(body), "Log Explorer") {
		t.Fatal("dashboard markup missing after query routes mounted")
	}
}
