package ui

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHandlerServesDashboardAndAssets(t *testing.T) {
	t.Parallel()

	h := Handler()

	index := serveUI(t, h, http.MethodGet, "/")
	if index.Code != http.StatusOK {
		t.Fatalf("GET / status = %d", index.Code)
	}
	if got := index.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Fatalf("GET / content-type = %q", got)
	}
	body := index.Body.String()
	for _, want := range []string{"Chronicle", "Log Explorer", "Live Tail", "Trace Waterfall", "Service Map", "Alerts"} {
		if !strings.Contains(body, want) {
			t.Fatalf("index missing %q", want)
		}
	}
	if strings.Contains(body, "cdn.") || strings.Contains(body, "unpkg.com") || strings.Contains(body, "jsdelivr") {
		t.Fatal("index references an external CDN")
	}

	js := serveUI(t, h, http.MethodGet, "/static/app.js")
	if js.Code != http.StatusOK {
		t.Fatalf("GET /static/app.js status = %d", js.Code)
	}
	if got := js.Header().Get("Content-Type"); got != "text/javascript; charset=utf-8" {
		t.Fatalf("app.js content-type = %q", got)
	}
	jsBody := js.Body.String()
	if !strings.Contains(jsBody, "/v1/query") || !strings.Contains(jsBody, "/v1/tail") {
		t.Fatal("app.js missing API calls")
	}
	if strings.Contains(jsBody, "https://") || strings.Contains(jsBody, "http://") {
		t.Fatal("app.js contains an external URL")
	}

	css := serveUI(t, h, http.MethodGet, "/styles.css")
	if css.Code != http.StatusOK {
		t.Fatalf("GET /styles.css status = %d", css.Code)
	}
	if got := css.Header().Get("Content-Type"); got != "text/css; charset=utf-8" {
		t.Fatalf("styles.css content-type = %q", got)
	}

	alias := serveUI(t, h, http.MethodGet, "/app.js")
	if alias.Code != http.StatusOK {
		t.Fatalf("GET /app.js status = %d", alias.Code)
	}
}

func TestHandlerSPAFallbackAndReservedPaths(t *testing.T) {
	t.Parallel()

	h := Handler()

	spa := serveUI(t, h, http.MethodGet, "/ui/traces")
	if spa.Code != http.StatusOK {
		t.Fatalf("GET /ui/traces status = %d", spa.Code)
	}
	if got := spa.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Fatalf("SPA content-type = %q", got)
	}
	if !strings.Contains(spa.Body.String(), "Chronicle") {
		t.Fatal("SPA fallback did not return index.html")
	}

	reserved := []string{"/v1/does-not-exist", "/v1/query", "/metrics", "/healthz", "/readyz", "/debug/pprof/"}
	for _, path := range reserved {
		rec := serveUI(t, h, http.MethodGet, path)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404", path, rec.Code)
		}
		body := rec.Body.String()
		if strings.Contains(body, "<html") || strings.Contains(body, "Log Explorer") {
			t.Fatalf("GET %s shadowed API path with UI markup: %s", path, body)
		}
		if !strings.Contains(body, "not found") {
			t.Fatalf("GET %s body = %q, want not found", path, body)
		}
	}

	missing := serveUI(t, h, http.MethodGet, "/no-such-page")
	if missing.Code != http.StatusNotFound {
		t.Fatalf("unknown path status = %d", missing.Code)
	}

	favicon := serveUI(t, h, http.MethodGet, "/favicon.ico")
	if favicon.Code != http.StatusNoContent {
		t.Fatalf("GET /favicon.ico status = %d, want 204", favicon.Code)
	}
}

func TestHandlerHeadAndMethodNotAllowed(t *testing.T) {
	t.Parallel()

	h := Handler()
	head := serveUI(t, h, http.MethodHead, "/")
	if head.Code != http.StatusOK {
		t.Fatalf("HEAD / status = %d", head.Code)
	}
	if head.Body.Len() != 0 {
		t.Fatalf("HEAD / wrote body %q", head.Body.String())
	}

	req := httptest.NewRequest(http.MethodPost, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST / status = %d", rec.Code)
	}
}

func TestEmbeddedAssetsHaveNoCDN(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"index.html", "styles.css", "app.js"} {
		data, err := staticRoot.Open(name)
		if err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		body, err := io.ReadAll(data)
		_ = data.Close()
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		text := string(body)
		for _, needle := range []string{"cdnjs", "unpkg.com", "jsdelivr", "googleapis.com", "cdn."} {
			if strings.Contains(text, needle) {
				t.Fatalf("%s contains %q", name, needle)
			}
		}
	}
}

func serveUI(t *testing.T, h http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}
