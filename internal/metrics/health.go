package metrics

import (
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// CheckFunc reports whether a named component is healthy. A nil error is a pass.
type CheckFunc func() error

// HealthChecker serves liveness and readiness probes.
type HealthChecker struct {
	started  time.Time
	now      func() time.Time
	draining atomic.Bool

	mu     sync.RWMutex
	checks map[string]CheckFunc
	order  []string
}

type liveResponse struct {
	Status        string  `json:"status"`
	UptimeSeconds float64 `json:"uptime_seconds"`
}

type readyResponse struct {
	Status string                 `json:"status"`
	Checks map[string]checkResult `json:"checks"`
}

type checkResult struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// NewHealthChecker constructs a checker whose uptime starts at now.
func NewHealthChecker() *HealthChecker {
	return &HealthChecker{
		started: time.Now(),
		now:     time.Now,
		checks:  make(map[string]CheckFunc),
	}
}

// StartedAt returns the liveness clock origin.
func (h *HealthChecker) StartedAt() time.Time {
	if h == nil {
		return time.Time{}
	}
	return h.started
}

// Register adds or replaces a named readiness check.
func (h *HealthChecker) Register(name string, check CheckFunc) {
	if h == nil || name == "" || check == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.checks[name]; !exists {
		h.order = append(h.order, name)
	}
	h.checks[name] = check
}

// SetDraining marks the process as shutting down. Ready then returns 503.
func (h *HealthChecker) SetDraining(draining bool) {
	if h == nil {
		return
	}
	h.draining.Store(draining)
}

// Draining reports whether shutdown has begun.
func (h *HealthChecker) Draining() bool {
	return h != nil && h.draining.Load()
}

// Live handles GET /healthz. The process is live while this handler can run.
func (h *HealthChecker) Live(w http.ResponseWriter, _ *http.Request) {
	uptime := 0.0
	if h != nil {
		now := time.Now
		if h.now != nil {
			now = h.now
		}
		uptime = now().Sub(h.started).Seconds()
		if uptime < 0 {
			uptime = 0
		}
	}
	writeJSON(w, http.StatusOK, liveResponse{Status: "ok", UptimeSeconds: uptime})
}

// Ready handles GET /readyz. All registered checks must pass and the process
// must not be draining.
func (h *HealthChecker) Ready(w http.ResponseWriter, _ *http.Request) {
	results := make(map[string]checkResult)
	ready := true
	if h != nil {
		h.mu.RLock()
		names := append([]string(nil), h.order...)
		checks := make(map[string]CheckFunc, len(h.checks))
		for name, check := range h.checks {
			checks[name] = check
		}
		h.mu.RUnlock()

		for _, name := range names {
			check := checks[name]
			if check == nil {
				continue
			}
			if err := check(); err != nil {
				ready = false
				results[name] = checkResult{Status: "fail", Error: err.Error()}
				continue
			}
			results[name] = checkResult{Status: "ok"}
		}
		if h.draining.Load() {
			ready = false
			results["shutdown"] = checkResult{Status: "fail", Error: "shutting down"}
		}
	}

	status := "ready"
	code := http.StatusOK
	if !ready {
		status = "not_ready"
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, readyResponse{Status: status, Checks: results})
}

// LiveHandler returns an HTTP handler for liveness probes.
func (h *HealthChecker) LiveHandler() http.Handler {
	return http.HandlerFunc(h.Live)
}

// ReadyHandler returns an HTTP handler for readiness probes.
func (h *HealthChecker) ReadyHandler() http.Handler {
	return http.HandlerFunc(h.Ready)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
