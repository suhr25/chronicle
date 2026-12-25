package main

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/loadgen"
)

func TestHelpListsBench(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"help"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	if !strings.Contains(stdout.String(), "bench") {
		t.Fatalf("help output %q missing bench", stdout.String())
	}
}

func TestBenchHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"bench", "-h"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "-protocol") {
		t.Fatalf("bench help %q missing -protocol", stderr.String())
	}
}

func TestParseBenchFlags(t *testing.T) {
	var stderr bytes.Buffer
	cfg, jsonOut, help, code := parseBenchFlags([]string{
		"--protocol", "otlp-grpc",
		"--url", "http://127.0.0.1:8080",
		"--grpc-addr", "127.0.0.1:4317",
		"--duration", "3s",
		"--rate", "25",
		"--workers", "2",
		"--batch-size", "4",
		"--error-rate", "0.1",
		"--json",
		"--seed", "9",
	}, &stderr)
	if code != 0 {
		t.Fatalf("code = %d stderr=%s", code, stderr.String())
	}
	if help {
		t.Fatal("did not expect help")
	}
	if !jsonOut {
		t.Fatal("expected json output")
	}
	if cfg.Protocol != loadgen.ProtocolOTLPGRPC {
		t.Fatalf("protocol = %s", cfg.Protocol)
	}
	if cfg.TargetHTTP != "http://127.0.0.1:8080" || cfg.TargetGRPC != "127.0.0.1:4317" {
		t.Fatalf("targets = %s %s", cfg.TargetHTTP, cfg.TargetGRPC)
	}
	if cfg.Duration != 3*time.Second || cfg.Rate != 25 || cfg.Workers != 2 || cfg.BatchSize != 4 {
		t.Fatalf("cfg = %+v", cfg)
	}
	if cfg.ErrorRate != 0.1 || cfg.Seed != 9 {
		t.Fatalf("error/seed = %v %d", cfg.ErrorRate, cfg.Seed)
	}
}

func TestBenchRejectsInvalidProtocol(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"bench", "--protocol", "smtp"}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2; stderr=%s", code, stderr.String())
	}
}

func TestBenchRejectsUnexpectedArgs(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"bench", "extra"}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2; stderr=%s", code, stderr.String())
	}
}
