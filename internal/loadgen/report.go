package loadgen

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Report is a snapshot of one generator run.
type Report struct {
	Protocol       string        `json:"protocol"`
	Elapsed        time.Duration `json:"elapsed"`
	Requests       int64         `json:"requests"`
	FailedRequests int64         `json:"failed_requests"`
	Traces         int64         `json:"traces"`
	Spans          int64         `json:"spans"`
	Logs           int64         `json:"logs"`
	BytesSent      int64         `json:"bytes_sent"`
	RequestsPerSec float64       `json:"requests_per_sec"`
	LogsPerSec     float64       `json:"logs_per_sec"`
	SpansPerSec    float64       `json:"spans_per_sec"`
	LatencyP50     time.Duration `json:"latency_p50"`
	LatencyP95     time.Duration `json:"latency_p95"`
	LatencyP99     time.Duration `json:"latency_p99"`
	LatencyMax     time.Duration `json:"latency_max"`
	LatencySamples int           `json:"latency_samples"`
}

type runStats struct {
	mu        sync.Mutex
	requests  int64
	failed    int64
	traces    int64
	spans     int64
	logs      int64
	bytes     int64
	latencies []time.Duration
}

func (s *runStats) addSuccess(traces, spans, logs int, bytes int64, latency time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests++
	s.traces += int64(traces)
	s.spans += int64(spans)
	s.logs += int64(logs)
	s.bytes += bytes
	s.latencies = append(s.latencies, latency)
}

func (s *runStats) addFailure(bytes int64, latency time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests++
	s.failed++
	s.bytes += bytes
	if latency > 0 {
		s.latencies = append(s.latencies, latency)
	}
}

func (s *runStats) snapshot(protocol Protocol, elapsed time.Duration) Report {
	s.mu.Lock()
	defer s.mu.Unlock()

	report := Report{
		Protocol:       protocol.String(),
		Elapsed:        elapsed,
		Requests:       s.requests,
		FailedRequests: s.failed,
		Traces:         s.traces,
		Spans:          s.spans,
		Logs:           s.logs,
		BytesSent:      s.bytes,
		LatencySamples: len(s.latencies),
	}
	seconds := elapsed.Seconds()
	if seconds > 0 {
		report.RequestsPerSec = float64(s.requests) / seconds
		report.LogsPerSec = float64(s.logs) / seconds
		report.SpansPerSec = float64(s.spans) / seconds
	}
	if len(s.latencies) > 0 {
		sorted := append([]time.Duration(nil), s.latencies...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
		report.LatencyP50 = percentile(sorted, 50)
		report.LatencyP95 = percentile(sorted, 95)
		report.LatencyP99 = percentile(sorted, 99)
		report.LatencyMax = sorted[len(sorted)-1]
	}
	return report
}

// Percentile returns the nearest-rank percentile of samples. p is in 0-100.
// An empty input returns 0.
func Percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return percentile(sorted, p)
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}
	rank := int((p/100)*float64(len(sorted)) + 0.999999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// FormatSummary renders a human-readable table of r.
func (r Report) FormatSummary() string {
	var b strings.Builder
	b.WriteString("Chronicle load generator summary\n")
	b.WriteString(strings.Repeat("-", 44) + "\n")
	writeRow(&b, "protocol", r.Protocol)
	writeRow(&b, "elapsed", r.Elapsed.Truncate(time.Millisecond).String())
	writeRow(&b, "requests", fmt.Sprintf("%d", r.Requests))
	writeRow(&b, "failed", fmt.Sprintf("%d", r.FailedRequests))
	writeRow(&b, "traces", fmt.Sprintf("%d", r.Traces))
	writeRow(&b, "spans", fmt.Sprintf("%d", r.Spans))
	writeRow(&b, "logs", fmt.Sprintf("%d", r.Logs))
	writeRow(&b, "bytes", fmt.Sprintf("%d", r.BytesSent))
	writeRow(&b, "req/sec", fmt.Sprintf("%.1f", r.RequestsPerSec))
	writeRow(&b, "logs/sec", fmt.Sprintf("%.1f", r.LogsPerSec))
	writeRow(&b, "spans/sec", fmt.Sprintf("%.1f", r.SpansPerSec))
	writeRow(&b, "p50", formatLatency(r.LatencyP50))
	writeRow(&b, "p95", formatLatency(r.LatencyP95))
	writeRow(&b, "p99", formatLatency(r.LatencyP99))
	writeRow(&b, "max", formatLatency(r.LatencyMax))
	return b.String()
}

// JSON returns indented JSON encoding of r.
func (r Report) JSON() ([]byte, error) {
	return json.MarshalIndent(r, "", "  ")
}

func writeRow(b *strings.Builder, key, value string) {
	fmt.Fprintf(b, "%-12s %s\n", key, value)
}

func formatLatency(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	if d < time.Millisecond {
		return d.String()
	}
	return fmt.Sprintf("%.3fms", float64(d)/float64(time.Millisecond))
}
