package loadgen

import (
	"strings"
	"testing"
	"time"
)

func TestPercentileNearestRank(t *testing.T) {
	t.Parallel()

	samples := make([]time.Duration, 100)
	for i := 0; i < 100; i++ {
		samples[i] = time.Duration(i+1) * time.Millisecond
	}
	if got := Percentile(samples, 50); got != 50*time.Millisecond {
		t.Fatalf("p50 = %s, want 50ms", got)
	}
	if got := Percentile(samples, 95); got != 95*time.Millisecond {
		t.Fatalf("p95 = %s, want 95ms", got)
	}
	if got := Percentile(samples, 99); got != 99*time.Millisecond {
		t.Fatalf("p99 = %s, want 99ms", got)
	}
	if got := Percentile(nil, 95); got != 0 {
		t.Fatalf("empty percentile = %s", got)
	}
}

func TestReportSnapshotAndSummary(t *testing.T) {
	t.Parallel()

	stats := &runStats{}
	for i := 1; i <= 100; i++ {
		stats.addSuccess(0, 1, 2, 32, time.Duration(i)*time.Millisecond)
	}
	stats.addTraces(10)

	report := stats.snapshot(ProtocolHTTP, 2*time.Second)
	if report.Requests != 100 {
		t.Fatalf("requests = %d", report.Requests)
	}
	if report.FailedRequests != 0 {
		t.Fatalf("failed = %d", report.FailedRequests)
	}
	if report.Traces != 10 || report.Spans != 100 || report.Logs != 200 {
		t.Fatalf("counts traces=%d spans=%d logs=%d", report.Traces, report.Spans, report.Logs)
	}
	if report.LatencyP50 != 50*time.Millisecond {
		t.Fatalf("p50 = %s", report.LatencyP50)
	}
	if report.LatencyMax != 100*time.Millisecond {
		t.Fatalf("max = %s", report.LatencyMax)
	}
	if report.LogsPerSec != 100 {
		t.Fatalf("logs/sec = %f", report.LogsPerSec)
	}

	summary := report.FormatSummary()
	for _, want := range []string{"protocol", "http", "p50", "p95", "p99", "logs/sec"} {
		if !strings.Contains(summary, want) {
			t.Fatalf("summary missing %q:\n%s", want, summary)
		}
	}
	payload, err := report.JSON()
	if err != nil {
		t.Fatalf("JSON: %v", err)
	}
	if !strings.Contains(string(payload), `"protocol": "http"`) {
		t.Fatalf("json = %s", payload)
	}
}

func TestConfigValidation(t *testing.T) {
	t.Parallel()

	if _, err := New(Config{Protocol: "smtp"}); err == nil {
		t.Fatal("expected invalid protocol")
	}
	if _, err := New(Config{ErrorRate: 1.5}); err == nil {
		t.Fatal("expected invalid error rate")
	}
	if _, err := New(Config{Workers: -1}); err == nil {
		t.Fatal("expected invalid workers")
	}
	runner, err := New(Config{})
	if err != nil {
		t.Fatalf("defaults: %v", err)
	}
	if runner.Config().Protocol != ProtocolHTTP {
		t.Fatalf("protocol = %s", runner.Config().Protocol)
	}
	if runner.Config().TargetHTTP != defaultTargetHTTP {
		t.Fatalf("target = %s", runner.Config().TargetHTTP)
	}
}
