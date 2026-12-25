package storage

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func TestConcurrentReadWriteFlush(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	cfg.FlushThreshold = 8 << 10
	cfg.FlushInterval = 20 * time.Millisecond
	eng := openTestEngine(t, cfg)
	ctx := context.Background()

	const writers = 4
	const perWriter = 50

	var (
		wg      sync.WaitGroup
		written atomic.Int64
		failed  atomic.Bool
	)

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				body := fmt.Sprintf("w%d-%d", id, i)
				ts := 1_700_000_000_000_100_000 + int64(id*perWriter+i)
				if err := eng.AppendLog(ctx, sampleLog(body, ts, model.SeverityInfo)); err != nil {
					failed.Store(true)
					t.Errorf("AppendLog: %v", err)
					return
				}
				span := sampleSpan(body, ts, testTraceID(byte(id+1)), testSpanID(byte(i+1)))
				if err := eng.AppendSpan(ctx, span); err != nil {
					failed.Store(true)
					t.Errorf("AppendSpan: %v", err)
					return
				}
				written.Add(1)
			}
		}(w)
	}

	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			if _, err := eng.QueryLogs(ctx, LogQuery{Limit: 10}); err != nil {
				failed.Store(true)
				t.Errorf("QueryLogs: %v", err)
				return
			}
			if _, err := eng.QuerySpans(ctx, SpanQuery{Limit: 10}); err != nil {
				failed.Store(true)
				t.Errorf("QuerySpans: %v", err)
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 8; i++ {
			if err := eng.Flush(ctx); err != nil {
				failed.Store(true)
				t.Errorf("Flush: %v", err)
				return
			}
			_ = eng.Stats()
			time.Sleep(5 * time.Millisecond)
		}
	}()

	wg.Wait()
	if failed.Load() {
		t.Fatal("concurrent workers failed")
	}
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("final Flush: %v", err)
	}

	logs, err := eng.QueryLogs(ctx, LogQuery{})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) != writers*perWriter {
		t.Fatalf("got %d logs, want %d", len(logs), writers*perWriter)
	}
	spans, err := eng.QuerySpans(ctx, SpanQuery{})
	if err != nil {
		t.Fatalf("QuerySpans: %v", err)
	}
	if len(spans) != writers*perWriter {
		t.Fatalf("got %d spans, want %d", len(spans), writers*perWriter)
	}
}
