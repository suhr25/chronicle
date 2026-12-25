package alert

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestWebhookPayloadAndSignature(t *testing.T) {
	t.Parallel()

	secret := "s3cr3t"
	var got Payload
	var raw []byte
	var header string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { _ = r.Body.Close() }()
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		raw = append([]byte(nil), body...)
		header = r.Header.Get(signatureHeader)
		if err := json.Unmarshal(body, &got); err != nil {
			t.Errorf("decode: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	disp := NewDispatcher(DispatcherOptions{Backoff: time.Millisecond, Timeout: time.Second})
	payload := Payload{
		EventID:     "evt-1",
		RuleID:      "rule-1",
		RuleName:    "errors",
		State:       StateFiring,
		Severity:    SeverityCritical,
		Value:       12,
		Threshold:   10,
		Condition:   ConditionGT,
		GroupKey:    "service=api",
		Labels:      map[string]string{"env": "prod"},
		StartedAt:   time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC),
		EvaluatedAt: time.Date(2026, 4, 1, 12, 1, 0, 0, time.UTC),
		Summary:     "errors firing",
	}
	rule := Rule{WebhookURL: srv.URL, WebhookSecret: secret}
	if err := disp.Notify(context.Background(), rule, payload); err != nil {
		t.Fatalf("Notify: %v", err)
	}
	if got.EventID != "evt-1" || got.RuleID != "rule-1" || got.State != StateFiring {
		t.Fatalf("payload = %+v", got)
	}
	if got.Value != 12 || got.Threshold != 10 || got.GroupKey != "service=api" {
		t.Fatalf("payload fields = %+v", got)
	}
	if !VerifySignature(secret, header, raw) {
		t.Fatalf("signature %q did not verify", header)
	}
	if VerifySignature("other", header, raw) {
		t.Fatal("signature verified with the wrong secret")
	}
}

func TestWebhookRetryOn500ThenSuccess(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { _ = r.Body.Close() }()
		_, _ = io.Copy(io.Discard, r.Body)
		n := attempts.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	disp := NewDispatcher(DispatcherOptions{Backoff: time.Millisecond, Timeout: time.Second})
	err := disp.Notify(context.Background(), Rule{WebhookURL: srv.URL}, Payload{EventID: "evt"})
	if err != nil {
		t.Fatalf("Notify: %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
}

func TestWebhookNoRetryOn400(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { _ = r.Body.Close() }()
		_, _ = io.Copy(io.Discard, r.Body)
		attempts.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(srv.Close)

	disp := NewDispatcher(DispatcherOptions{Backoff: time.Millisecond, Timeout: time.Second})
	err := disp.Notify(context.Background(), Rule{WebhookURL: srv.URL}, Payload{EventID: "evt"})
	if err == nil {
		t.Fatal("expected 400 error")
	}
	if attempts.Load() != 1 {
		t.Fatalf("attempts = %d, want 1", attempts.Load())
	}
}

func TestWebhookHonorsContextCancel(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { _ = r.Body.Close() }()
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	disp := NewDispatcher(DispatcherOptions{Backoff: 2 * time.Second, Timeout: time.Second})
	done := make(chan error, 1)
	go func() {
		done <- disp.Notify(ctx, Rule{WebhookURL: srv.URL}, Payload{EventID: "evt"})
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("webhook was not called")
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected cancellation error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Notify did not return after cancel")
	}
}
