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

func TestConcurrentWriteFlushQueryCompactRetain(t *testing.T) {
	t.Parallel()

	cfg := testConfig(t)
	cfg.FlushThreshold = 4 << 10
	cfg.FlushInterval = 15 * time.Millisecond
	cfg.CompactionInterval = 20 * time.Millisecond
	cfg.CompactionMinBlocks = 2
	cfg.CompactionMaxBlocks = 4
	cfg.CompactionTargetBytes = 1 << 20
	cfg.RetentionTTL = 24 * time.Hour
	eng := openTestEngine(t, cfg)
	ctx := context.Background()

	const writers = 3
	const perWriter = 40

	var (
		wg     sync.WaitGroup
		failed atomic.Bool
	)

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				ts := time.Now().UnixNano() + int64(id*perWriter+i)
				body := fmt.Sprintf("c%d-%d", id, i)
				if err := eng.AppendLog(ctx, sampleLog(body, ts, model.SeverityInfo)); err != nil {
					failed.Store(true)
					t.Errorf("AppendLog: %v", err)
					return
				}
				span := sampleSpan(body, ts, testTraceID(byte(id+1)), testSpanID(byte((i%200)+1)))
				if err := eng.AppendSpan(ctx, span); err != nil {
					failed.Store(true)
					t.Errorf("AppendSpan: %v", err)
					return
				}
			}
		}(w)
	}

	wg.Add(4)
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			if _, err := eng.QueryLogs(ctx, LogQuery{Limit: 20}); err != nil {
				failed.Store(true)
				t.Errorf("QueryLogs: %v", err)
				return
			}
			if _, err := eng.QuerySpans(ctx, SpanQuery{Limit: 20}); err != nil {
				failed.Store(true)
				t.Errorf("QuerySpans: %v", err)
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			if err := eng.Flush(ctx); err != nil {
				failed.Store(true)
				t.Errorf("Flush: %v", err)
				return
			}
			time.Sleep(4 * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 8; i++ {
			if err := eng.CompactOnce(ctx); err != nil {
				failed.Store(true)
				t.Errorf("CompactOnce: %v", err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 8; i++ {
			if err := eng.EnforceRetention(ctx); err != nil {
				failed.Store(true)
				t.Errorf("EnforceRetention: %v", err)
				return
			}
			_ = eng.Stats()
			_ = eng.CompactionStats()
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
	if err := eng.CompactOnce(ctx); err != nil {
		t.Fatalf("final CompactOnce: %v", err)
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
