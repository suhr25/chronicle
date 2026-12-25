// Package metrics exposes Chronicle self-metrics, health probes, and optional
// pprof handlers.
//
// A Registry emits Prometheus text exposition format using only the standard
// library. HTTP middleware records request counts, durations, and in-flight
// gauges while preserving http.Flusher and http.Hijacker so Server-Sent Events
// and WebSocket upgrades keep working. Collectors snapshot storage, ingest,
// live tail, alerting, and Go runtime stats at scrape time. HealthChecker
// serves liveness and component-aware readiness probes. pprof routes mount
// only when explicitly enabled.
package metrics
