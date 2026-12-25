package wal

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
)

func sampleLog(body string) model.LogEntry {
	trace, _ := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	span, _ := model.ParseSpanID("00f067aa0ba902b7")
	return model.LogEntry{
		Timestamp:         1_700_000_000_000_000_000,
		ObservedTimestamp: 1_700_000_000_000_000_100,
		Severity:          model.SeverityInfo,
		Service:           "checkout",
		Body:              body,
		TraceID:           trace,
		SpanID:            span,
		Labels:            model.NewLabels("env", "prod"),
		Attributes:        map[string]string{"http.method": "POST"},
	}
}

func sampleSpan(name string) model.Span {
	trace, _ := model.ParseTraceID("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := model.ParseSpanID("00f067aa0ba902b7")
	parent, _ := model.ParseSpanID("aaaaaaaaaaaaaaaa")
	return model.Span{
		TraceID:       trace,
		SpanID:        spanID,
		ParentSpanID:  parent,
		Name:          name,
		Service:       "checkout",
		Kind:          model.SpanKindServer,
		StartTime:     1_700_000_000_000_000_000,
		EndTime:       1_700_000_000_000_000_250,
		StatusCode:    model.SpanStatusOk,
		StatusMessage: "ok",
		Labels:        model.NewLabels("env", "prod"),
		Attributes:    map[string]string{"http.status": "200"},
	}
}

func testOptions(t *testing.T) Options {
	t.Helper()
	return Options{
		Dir:         t.TempDir(),
		SegmentSize: 64 << 20,
		SyncPolicy:  SyncNever,
		BufferSize:  4096,
	}
}

func openTestWAL(t *testing.T, opts Options) *WAL {
	t.Helper()
	w, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		_ = w.Close()
	})
	return w
}

func replayAll(t *testing.T, dir string) ([]Record, ReplayStats) {
	t.Helper()
	var recs []Record
	stats, err := Replay(dir, func(rec Record) error {
		recs = append(recs, rec)
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	return recs, stats
}

func TestOpenCreatesDirectoryAndSegment(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "wal")
	w := openTestWAL(t, Options{Dir: dir, SyncPolicy: SyncNever})
	if w.ActiveSegmentID() != 1 {
		t.Fatalf("ActiveSegmentID = %d, want 1", w.ActiveSegmentID())
	}
	if w.LastLSN() != 0 {
		t.Fatalf("LastLSN = %d, want 0", w.LastLSN())
	}
	if _, err := os.Stat(filepath.Join(dir, "00000000000000000001.wal")); err != nil {
		t.Fatalf("segment file: %v", err)
	}
}

func TestAppendLogSpanAndBatchRoundTrip(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	w := openTestWAL(t, opts)

	logEntry := sampleLog("order accepted")
	span := sampleSpan("POST /checkout")
	lsn1, err := w.AppendLog(&logEntry)
	if err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
	lsn2, err := w.AppendSpan(&span)
	if err != nil {
		t.Fatalf("AppendSpan: %v", err)
	}
	batchLog := sampleLog("batch log")
	batchSpan := sampleSpan("batch span")
	lsn3, err := w.AppendBatch([]*model.LogEntry{&batchLog}, []*model.Span{&batchSpan})
	if err != nil {
		t.Fatalf("AppendBatch: %v", err)
	}
	if lsn1 != 1 || lsn2 != 2 || lsn3 != 4 {
		t.Fatalf("lsns = %d,%d,%d want 1,2,4", lsn1, lsn2, lsn3)
	}
	if closeErr := w.Close(); closeErr != nil {
		t.Fatalf("Close: %v", closeErr)
	}

	recs, stats := replayAll(t, opts.Dir)
	if stats.RecordsReplayed != 4 || stats.LastLSN != 4 || stats.TornTail {
		t.Fatalf("replay stats = %+v", stats)
	}
	if recs[0].Type != RecordTypeLog || recs[0].Log.Body != "order accepted" {
		t.Fatalf("record 0 = %+v", recs[0])
	}
	if recs[1].Type != RecordTypeSpan || recs[1].Span.Name != "POST /checkout" {
		t.Fatalf("record 1 = %+v", recs[1])
	}
	if recs[2].Log.Body != "batch log" || recs[3].Span.Name != "batch span" {
		t.Fatalf("batch records = %+v %+v", recs[2], recs[3])
	}

	reopened := openTestWAL(t, opts)
	if reopened.LastLSN() != 4 {
		t.Fatalf("reopened LastLSN = %d, want 4", reopened.LastLSN())
	}
	next := sampleLog("after reopen")
	lsn, err := reopened.AppendLog(&next)
	if err != nil {
		t.Fatalf("AppendLog after reopen: %v", err)
	}
	if lsn != 5 {
		t.Fatalf("lsn after reopen = %d, want 5", lsn)
	}
}

func TestRotationAndTruncateBefore(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	opts.SegmentSize = 1024
	w := openTestWAL(t, opts)

	for i := 0; i < 40; i++ {
		entry := sampleLog("rotate")
		if _, err := w.AppendLog(&entry); err != nil {
			t.Fatalf("AppendLog %d: %v", i, err)
		}
	}
	if w.ActiveSegmentID() < 2 {
		t.Fatalf("expected rotation, active segment = %d", w.ActiveSegmentID())
	}
	beforeRotate := w.ActiveSegmentID()
	if err := w.Rotate(); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if w.ActiveSegmentID() != beforeRotate+1 {
		t.Fatalf("active after explicit rotate = %d, want %d", w.ActiveSegmentID(), beforeRotate+1)
	}
	entry := sampleLog("after rotate")
	if _, err := w.AppendLog(&entry); err != nil {
		t.Fatalf("AppendLog after rotate: %v", err)
	}

	active := w.ActiveSegmentID()
	if err := w.TruncateBefore(active); err != nil {
		t.Fatalf("TruncateBefore: %v", err)
	}
	stats := w.Stats()
	if stats.FirstSegmentID != active || stats.SegmentCount != 1 {
		t.Fatalf("stats after truncate = %+v", stats)
	}
	if _, err := os.Stat(filepath.Join(opts.Dir, segmentName(1))); !os.IsNotExist(err) {
		t.Fatalf("segment 1 should be removed, err=%v", err)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	recs, replayStats := replayAll(t, opts.Dir)
	if replayStats.RecordsReplayed == 0 {
		t.Fatal("expected remaining records after truncate")
	}
	if recs[0].LSN == 0 {
		t.Fatal("remaining records should keep original LSNs")
	}

	reopened := openTestWAL(t, opts)
	if reopened.ActiveSegmentID() != active {
		t.Fatalf("reopened active = %d, want %d", reopened.ActiveSegmentID(), active)
	}
}

func TestSyncPolicies(t *testing.T) {
	t.Parallel()

	policies := []SyncPolicy{SyncAlways, SyncInterval, SyncNever}
	for _, policy := range policies {
		policy := policy
		t.Run(policy.String(), func(t *testing.T) {
			t.Parallel()

			opts := testOptions(t)
			opts.SyncPolicy = policy
			opts.SyncInterval = 20 * time.Millisecond
			w := openTestWAL(t, opts)

			entry := sampleLog(policy.String())
			if _, err := w.AppendLog(&entry); err != nil {
				t.Fatalf("AppendLog: %v", err)
			}
			if policy == SyncInterval {
				deadline := time.Now().Add(time.Second)
				for time.Now().Before(deadline) {
					if w.Stats().SyncCount > 0 {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				if w.Stats().SyncCount == 0 {
					t.Fatal("interval sync loop did not fsync")
				}
			}
			if err := w.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			recs, stats := replayAll(t, opts.Dir)
			if stats.RecordsReplayed != 1 || recs[0].Log.Body != policy.String() {
				t.Fatalf("replay = %+v records=%+v", stats, recs)
			}
		})
	}
}

func TestConcurrentWriters(t *testing.T) {
	t.Parallel()

	opts := testOptions(t)
	w := openTestWAL(t, opts)

	const goroutines = 8
	const perG = 50
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				if id%2 == 0 {
					entry := sampleLog("concurrent")
					if _, err := w.AppendLog(&entry); err != nil {
						errCh <- err
						return
					}
					continue
				}
				span := sampleSpan("concurrent")
				if _, err := w.AppendSpan(&span); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent append: %v", err)
	}

	want := uint64(goroutines * perG)
	if w.LastLSN() != want {
		t.Fatalf("LastLSN = %d, want %d", w.LastLSN(), want)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	recs, stats := replayAll(t, opts.Dir)
	if stats.RecordsReplayed != int(want) {
		t.Fatalf("replayed %d, want %d", stats.RecordsReplayed, want)
	}
	seen := make(map[uint64]struct{}, len(recs))
	for _, rec := range recs {
		if rec.LSN == 0 || rec.LSN > want {
			t.Fatalf("unexpected lsn %d", rec.LSN)
		}
		if _, ok := seen[rec.LSN]; ok {
			t.Fatalf("duplicate lsn %d", rec.LSN)
		}
		seen[rec.LSN] = struct{}{}
	}
}

func TestInvalidOptionsAndClosedWAL(t *testing.T) {
	t.Parallel()

	if _, err := Open(Options{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("empty dir error = %v", err)
	}
	if _, err := Open(Options{Dir: t.TempDir(), SegmentSize: 16}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("tiny segment error = %v", err)
	}
	if _, err := Open(Options{Dir: t.TempDir(), SyncPolicy: 99}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("bad policy error = %v", err)
	}

	w := openTestWAL(t, testOptions(t))
	if _, err := w.AppendLog(nil); err == nil {
		t.Fatal("nil log should fail")
	}
	if _, err := w.AppendSpan(nil); err == nil {
		t.Fatal("nil span should fail")
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	entry := sampleLog("closed")
	if _, err := w.AppendLog(&entry); !errors.Is(err, ErrWALClosed) {
		t.Fatalf("append after close = %v", err)
	}
	if err := w.Sync(); !errors.Is(err, ErrWALClosed) {
		t.Fatalf("sync after close = %v", err)
	}
	if err := w.Rotate(); !errors.Is(err, ErrWALClosed) {
		t.Fatalf("rotate after close = %v", err)
	}
	if err := w.TruncateBefore(1); !errors.Is(err, ErrWALClosed) {
		t.Fatalf("truncate after close = %v", err)
	}
}

func TestEmptyBatchReturnsLastLSN(t *testing.T) {
	t.Parallel()

	w := openTestWAL(t, testOptions(t))
	lsn, err := w.AppendBatch(nil, nil)
	if err != nil {
		t.Fatalf("empty batch: %v", err)
	}
	if lsn != 0 {
		t.Fatalf("empty batch lsn = %d, want 0", lsn)
	}
	entry := sampleLog("one")
	if _, appendErr := w.AppendLog(&entry); appendErr != nil {
		t.Fatalf("AppendLog: %v", appendErr)
	}
	lsn, err = w.AppendBatch(nil, nil)
	if err != nil {
		t.Fatalf("empty batch after write: %v", err)
	}
	if lsn != 1 {
		t.Fatalf("empty batch lsn = %d, want 1", lsn)
	}
}
