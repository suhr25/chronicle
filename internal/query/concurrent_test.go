package query

import (
	"context"
	"sync"
	"testing"

	"github.com/suhr25/chronicle/internal/model"
)

func TestExecuteConcurrentQueries(t *testing.T) {
	t.Parallel()

	eng, qe := openQueryEngine(t)
	ctx := context.Background()
	for i := 0; i < 20; i++ {
		writeLog(t, eng, logFixture("api", "prod", "/v1/a", "timeout", int64(1_000+i), model.SeverityError, "1"))
	}
	if err := eng.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	for i := 0; i < 10; i++ {
		writeLog(t, eng, logFixture("web", "dev", "/health", "ok", int64(2_000+i), model.SeverityInfo, "1"))
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := qe.Execute(ctx, Request{Query: `logs service="api" ~"timeout" | count`, Limit: 10})
			if err != nil {
				errCh <- err
				return
			}
			if len(res.Aggregates) != 1 || res.Aggregates[0].Value != 20 {
				errCh <- errString("unexpected concurrent count")
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			writeLog(t, eng, logFixture("api", "prod", "/v1/b", "live", int64(3_000+i), model.SeverityInfo, "1"))
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
}

type errString string

func (e errString) Error() string { return string(e) }
