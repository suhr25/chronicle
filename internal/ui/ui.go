package ui

import (
	"embed"
	"io/fs"
	"net/http"
	"path"
	"strings"
)

//go:embed static/*
var embedded embed.FS

var staticRoot fs.FS

func init() {
	sub, err := fs.Sub(embedded, "static")
	if err != nil {
		panic("ui: embed static assets: " + err.Error())
	}
	staticRoot = sub
}

// Handler returns an HTTP handler for the embedded dashboard assets.
func Handler() http.Handler {
	return http.HandlerFunc(serve)
}

// Register mounts the dashboard on mux. The catch-all pattern is less
// specific than Chronicle API routes, and the handler itself returns 404 for
// reserved API, metrics, health, and debug paths. The pattern omits a method
// so it does not conflict with method-less pprof registrations.
func Register(mux *http.ServeMux) {
	if mux == nil {
		return
	}
	mux.Handle("/", Handler())
}

func serve(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	reqPath := cleanPath(r.URL.Path)
	if reqPath == "/favicon.ico" {
		w.Header().Set("Cache-Control", "public, max-age=3600")
		w.WriteHeader(http.StatusNoContent)
		return
	}

	if isReservedPath(reqPath) {
		writeNotFound(w, r)
		return
	}

	if name, ok := staticFile(reqPath); ok {
		serveFile(w, r, name)
		return
	}

	if isSPAPath(reqPath) {
		serveFile(w, r, "index.html")
		return
	}

	writeNotFound(w, r)
}

func cleanPath(raw string) string {
	if raw == "" {
		return "/"
	}
	cleaned := path.Clean("/" + raw)
	if cleaned == "." {
		return "/"
	}
	return cleaned
}

func isReservedPath(p string) bool {
	switch p {
	case "/metrics", "/healthz", "/readyz", "/v1", "/debug":
		return true
	}
	return strings.HasPrefix(p, "/v1/") || strings.HasPrefix(p, "/debug/")
}

func isSPAPath(p string) bool {
	return p == "/" || p == "/index.html" || p == "/ui" || strings.HasPrefix(p, "/ui/")
}

func staticFile(p string) (string, bool) {
	switch p {
	case "/app.js", "/styles.css":
		return strings.TrimPrefix(p, "/"), true
	}
	if !strings.HasPrefix(p, "/static/") {
		return "", false
	}
	name := strings.TrimPrefix(p, "/static/")
	if name == "" || strings.Contains(name, "/") {
		return "", false
	}
	switch name {
	case "index.html", "app.js", "styles.css":
		return name, true
	default:
		return "", false
	}
}

func serveFile(w http.ResponseWriter, r *http.Request, name string) {
	data, err := fs.ReadFile(staticRoot, name)
	if err != nil {
		writeNotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", contentType(name))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if name == "index.html" {
		w.Header().Set("Cache-Control", "no-cache")
	} else {
		w.Header().Set("Cache-Control", "public, max-age=3600")
	}
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func contentType(name string) string {
	switch path.Ext(name) {
	case ".html":
		return "text/html; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".js":
		return "text/javascript; charset=utf-8"
	default:
		return "application/octet-stream"
	}
}

func writeNotFound(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNotFound)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write([]byte(`{"error":"not found","message":"not found"}` + "\n"))
}
