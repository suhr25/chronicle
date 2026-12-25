package app

import (
	"context"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func TestStorageComponentStartStop(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Storage.DataDir = t.TempDir()
	store := NewStorage(cfg.Storage)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := store.Start(ctx); err != nil {
		t.Fatalf("Start() unexpected error: %v", err)
	}
	eng := store.Engine()
	if eng == nil {
		t.Fatal("expected opened engine")
	}

	entry := model.LogEntry{
		Timestamp: 1_700_000_000_000_000_000,
		Severity:  model.SeverityInfo,
		Service:   "checkout",
		Body:      "component",
	}
	if err := eng.AppendLog(ctx, entry); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}

	if err := store.Stop(ctx); err != nil {
		t.Fatalf("Stop() unexpected error: %v", err)
	}
	if store.Engine() != nil {
		t.Fatal("engine should be cleared after Stop")
	}
	if err := store.Stop(ctx); err != nil {
		t.Fatalf("second Stop() unexpected error: %v", err)
	}
}

func TestStorageComponentStopWithoutStart(t *testing.T) {
	t.Parallel()

	store := NewStorage(testConfig().Storage)
	if err := store.Stop(context.Background()); err != nil {
		t.Fatalf("Stop() unexpected error: %v", err)
	}
}
