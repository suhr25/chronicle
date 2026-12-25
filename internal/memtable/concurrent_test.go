package memtable

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func TestConcurrentWritersReadersRotator(t *testing.T) {
	t.Parallel()

	mgr, err := NewManager(Options{ShardCount: 8, MaxBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}

	const writers = 8
	const readers = 4
	const perWriter = 80

	var (
		writerWG sync.WaitGroup
		readerWG sync.WaitGroup
		stop     atomic.Bool
		inserted atomic.Int64
		lsnSeq   atomic.Uint64
	)

	writerWG.Add(writers)
	for g := 0; g < writers; g++ {
		go func(id int) {
			defer writerWG.Done()
			trace := mustTraceConcurrent(id)
			for i := 0; i < perWriter; i++ {
				lsn := lsnSeq.Add(1)
				if i%2 == 0 {
					entry := sampleLog(fmt.Sprintf("w%d-%d", id, i), 1_700_000_000_000_000_000+int64(i), model.NewLabels("writer", fmt.Sprintf("%d", id)))
					if err := insertLogRetry(mgr, &entry, lsn); err != nil {
						t.Errorf("insert log: %v", err)
						return
					}
				} else {
					span := sampleSpan(fmt.Sprintf("op-%d", i), 1_700_000_000_000_000_000+int64(i), trace, spanIDFrom(id, i))
					if err := insertSpanRetry(mgr, &span, lsn); err != nil {
						t.Errorf("insert span: %v", err)
						return
					}
				}
				inserted.Add(1)
			}
		}(g)
	}

	readerWG.Add(readers)
	for r := 0; r < readers; r++ {
		go func() {
			defer readerWG.Done()
			for !stop.Load() {
				_ = mgr.QueryLogs(LogFilter{Limit: 16})
				_ = mgr.QuerySpans(SpanFilter{Limit: 16})
				_ = mgr.GetTrace(mustTraceConcurrent(0))
				_ = mgr.Active().QueryLogs(LogFilter{Limit: 8})
				for _, snap := range mgr.Frozen() {
					_ = snap.QueryLogs(LogFilter{Limit: 8})
					_ = snap.GetTrace(mustTraceConcurrent(1))
				}
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		writerWG.Wait()
		close(done)
	}()

	rotations := 0
	for {
		select {
		case <-done:
			goto finished
		default:
			mgr.Rotate()
			rotations++
			if rotations%3 == 0 {
				frozen := mgr.Frozen()
				if len(frozen) > 0 {
					mgr.MarkFlushed(frozen[0].ID)
				}
			}
		}
	}

finished:
	stop.Store(true)
	readerWG.Wait()
	if inserted.Load() != int64(writers*perWriter) {
		t.Fatalf("inserted %d, want %d", inserted.Load(), writers*perWriter)
	}

	final := mgr.Rotate()
	var logs, spans int64
	for _, snap := range mgr.Frozen() {
		logs += snap.LogCount
		spans += snap.SpanCount
	}
	if logs+spans == 0 && final.LogCount+final.SpanCount == 0 {
		t.Fatal("expected remaining records after concurrent writes")
	}

	_ = mgr.QueryLogs(LogFilter{})
	_ = mgr.QuerySpans(SpanFilter{})
	_ = mgr.GetTrace(mustTraceConcurrent(3))
}

func insertLogRetry(mgr *Manager, entry *model.LogEntry, lsn uint64) error {
	for {
		err := mgr.Active().InsertLog(entry, lsn)
		if errors.Is(err, ErrTableFrozen) {
			continue
		}
		return err
	}
}

func insertSpanRetry(mgr *Manager, span *model.Span, lsn uint64) error {
	for {
		err := mgr.Active().InsertSpan(span, lsn)
		if errors.Is(err, ErrTableFrozen) {
			continue
		}
		return err
	}
}

func mustTraceConcurrent(id int) model.TraceID {
	var trace model.TraceID
	trace[0] = byte(id + 1)
	trace[15] = byte(id + 7)
	return trace
}

func spanIDFrom(writer, i int) model.SpanID {
	var id model.SpanID
	id[0] = byte(writer + 1)
	id[1] = byte(i + 1)
	id[7] = 1
	return id
}
