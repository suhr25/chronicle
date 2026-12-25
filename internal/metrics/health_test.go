package metrics

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthzAlwaysOK(t *testing.T) {
	t.Parallel()

	h := NewHealthChecker()
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.Live(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var payload liveResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("json: %v", err)
	}
	if payload.Status != "ok" {
		t.Fatalf("status = %q", payload.Status)
	}
	if payload.UptimeSeconds < 0 {
		t.Fatalf("uptime = %v", payload.UptimeSeconds)
	}
}

func TestReadyzPassesAndFails(t *testing.T) {
	t.Parallel()

	h := NewHealthChecker()
	h.Register("storage", func() error { return nil })
	h.Register("ingest", func() error { return nil })

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	h.Ready(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("ready status = %d body=%s", rec.Code, rec.Body.String())
	}
	var payload readyResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("json: %v", err)
	}
	if payload.Status != "ready" {
		t.Fatalf("status = %q", payload.Status)
	}
	if payload.Checks["storage"].Status != "ok" || payload.Checks["ingest"].Status != "ok" {
		t.Fatalf("checks = %+v", payload.Checks)
	}

	h.Register("ingest", func() error { return errors.New("ingest is closed") })
	failRec := httptest.NewRecorder()
	h.Ready(failRec, req)
	if failRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("fail status = %d", failRec.Code)
	}
	if err := json.Unmarshal(failRec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("json: %v", err)
	}
	if payload.Status != "not_ready" {
		t.Fatalf("status = %q", payload.Status)
	}
	if payload.Checks["ingest"].Status != "fail" {
		t.Fatalf("ingest check = %+v", payload.Checks["ingest"])
	}
}

func TestReadyzDraining(t *testing.T) {
	t.Parallel()

	h := NewHealthChecker()
	h.Register("storage", func() error { return nil })
	h.SetDraining(true)

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	h.Ready(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", rec.Code)
	}
	var payload readyResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("json: %v", err)
	}
	if payload.Status != "not_ready" {
		t.Fatalf("status = %q", payload.Status)
	}
	if payload.Checks["shutdown"].Status != "fail" {
		t.Fatalf("shutdown check = %+v", payload.Checks)
	}

	live := httptest.NewRecorder()
	h.Live(live, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if live.Code != http.StatusOK {
		t.Fatalf("liveness during drain = %d", live.Code)
	}
}
