package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/config"
)

func TestRunnerStartsAndStopsOnContextCancel(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	comp := &stubComponent{
		name: "alpha",
		onStart: func(context.Context) error {
			close(started)
			return nil
		},
	}

	cfg := testConfig()
	runner := New(cfg, testLogger(), []Component{comp})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("component did not start")
	}

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not return after cancel")
	}

	if atomic.LoadInt32(&comp.starts) != 1 {
		t.Fatalf("starts = %d, want 1", comp.starts)
	}
	if atomic.LoadInt32(&comp.stops) != 1 {
		t.Fatalf("stops = %d, want 1", comp.stops)
	}
}

func TestRunnerGracefulShutdownOnSignal(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	comp := &stubComponent{
		name: "signal-target",
		onStart: func(context.Context) error {
			close(started)
			return nil
		},
	}

	sigCh := make(chan os.Signal, 1)
	runner := New(testConfig(), testLogger(), []Component{comp}, WithSignalChannel(sigCh))

	done := make(chan error, 1)
	go func() { done <- runner.Run(context.Background()) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("component did not start")
	}

	sigCh <- syscall.SIGTERM

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not return after SIGTERM")
	}

	if atomic.LoadInt32(&comp.stops) != 1 {
		t.Fatalf("stops = %d, want 1", comp.stops)
	}
}

func TestRunnerStopsComponentsInReverseOrder(t *testing.T) {
	t.Parallel()

	var (
		mu    sync.Mutex
		order []string
	)
	record := func(name string) {
		mu.Lock()
		order = append(order, name)
		mu.Unlock()
	}

	first := &stubComponent{name: "first", onStop: func(context.Context) error { record("first"); return nil }}
	second := &stubComponent{name: "second", onStop: func(context.Context) error { record("second"); return nil }}
	started := make(chan struct{})
	second.onStart = func(context.Context) error {
		close(started)
		return nil
	}

	sigCh := make(chan os.Signal, 1)
	runner := New(testConfig(), testLogger(), []Component{first, second}, WithSignalChannel(sigCh))

	done := make(chan error, 1)
	go func() { done <- runner.Run(context.Background()) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("components did not start")
	}
	sigCh <- syscall.SIGINT

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not return")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "second" || order[1] != "first" {
		t.Fatalf("stop order = %v, want [second first]", order)
	}
}

func TestRunnerStartFailureStopsStartedComponents(t *testing.T) {
	t.Parallel()

	first := &stubComponent{name: "first"}
	second := &stubComponent{
		name: "second",
		onStart: func(context.Context) error {
			return errors.New("boom")
		},
	}

	runner := New(testConfig(), testLogger(), []Component{first, second})
	err := runner.Run(context.Background())
	if err == nil {
		t.Fatal("expected start error")
	}
	if atomic.LoadInt32(&first.starts) != 1 || atomic.LoadInt32(&first.stops) != 1 {
		t.Fatalf("first component starts=%d stops=%d, want 1/1", first.starts, first.stops)
	}
	if atomic.LoadInt32(&second.stops) != 0 {
		t.Fatalf("failed component should not be stopped, stops=%d", second.stops)
	}
}

func TestRunnerShutdownTimeout(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	comp := &stubComponent{
		name: "slow",
		onStart: func(context.Context) error {
			close(started)
			return nil
		},
		onStop: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}

	cfg := testConfig()
	cfg.Server.ShutdownTimeout = 50 * time.Millisecond
	sigCh := make(chan os.Signal, 1)
	runner := New(cfg, testLogger(), []Component{comp}, WithSignalChannel(sigCh))

	done := make(chan error, 1)
	go func() { done <- runner.Run(context.Background()) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("component did not start")
	}
	sigCh <- syscall.SIGTERM

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected shutdown timeout error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not return after shutdown timeout")
	}
}

func TestHTTPServerHealthAndShutdown(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Server.HTTPAddr = "127.0.0.1:0"
	server := NewHTTPServer(cfg.Server, testLogger())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := server.Start(ctx); err != nil {
		t.Fatalf("Start() unexpected error: %v", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+server.Addr()+"/healthz", nil)
	if err != nil {
		t.Fatalf("build /healthz request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	var payload struct {
		Status        string  `json:"status"`
		UptimeSeconds float64 `json:"uptime_seconds"`
	}
	if err = json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("health body is not JSON: %v", err)
	}
	if payload.Status != "ok" {
		t.Fatalf("status payload = %+v", payload)
	}

	readyReq, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+server.Addr()+"/readyz", nil)
	if err != nil {
		t.Fatalf("build /readyz request: %v", err)
	}
	ready, err := http.DefaultClient.Do(readyReq)
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	_ = ready.Body.Close()
	if ready.StatusCode != http.StatusOK {
		t.Fatalf("ready status = %d, want 200", ready.StatusCode)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := server.Stop(stopCtx); err != nil {
		t.Fatalf("Stop() unexpected error: %v", err)
	}
}

func TestHTTPServerStopWithoutStart(t *testing.T) {
	t.Parallel()

	server := NewHTTPServer(testConfig().Server, nil)
	if err := server.Stop(context.Background()); err != nil {
		t.Fatalf("Stop() unexpected error: %v", err)
	}
}

func TestNewUsesDefaultLogger(t *testing.T) {
	t.Parallel()

	runner := New(testConfig(), nil, nil)
	if runner.log == nil {
		t.Fatal("expected default logger")
	}
}

type stubComponent struct {
	name    string
	onStart func(context.Context) error
	onStop  func(context.Context) error
	starts  int32
	stops   int32
}

func (s *stubComponent) Name() string { return s.name }

func (s *stubComponent) Start(ctx context.Context) error {
	atomic.AddInt32(&s.starts, 1)
	if s.onStart != nil {
		return s.onStart(ctx)
	}
	return nil
}

func (s *stubComponent) Stop(ctx context.Context) error {
	atomic.AddInt32(&s.stops, 1)
	if s.onStop != nil {
		return s.onStop(ctx)
	}
	return nil
}

func testConfig() config.Config {
	cfg := config.Default()
	cfg.Server.HTTPAddr = "127.0.0.1:0"
	cfg.Server.GRPCAddr = "127.0.0.1:0"
	cfg.OTLP.GRPCAddr = "127.0.0.1:0"
	cfg.Server.ShutdownTimeout = 2 * time.Second
	return cfg
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
