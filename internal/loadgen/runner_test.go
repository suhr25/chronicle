package loadgen

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/storage"
	"github.com/suhr25/chronicle/internal/trace"
)

func TestExportAllProtocolsQueryable(t *testing.T) {
	protocols := []Protocol{ProtocolHTTP, ProtocolOTLPHTTP, ProtocolOTLPGRPC}
	for _, protocol := range protocols {
		protocol := protocol
		t.Run(string(protocol), func(t *testing.T) {
			srv := startTestServer(t)
			cfg := Config{
				Protocol:   protocol,
				TargetHTTP: srv.httpURL,
				TargetGRPC: srv.grpcAddr,
				Workers:    2,
				Duration:   400 * time.Millisecond,
				BatchSize:  2,
				ErrorRate:  0.1,
				Seed:       11,
			}
			if protocol == ProtocolHTTP {
				cfg.Gzip = true
			}

			report, err := Run(context.Background(), cfg)
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			if report.FailedRequests != 0 {
				t.Fatalf("failed requests = %d report=%+v", report.FailedRequests, report)
			}
			if report.Traces == 0 || report.Spans == 0 || report.Logs == 0 {
				t.Fatalf("empty report %+v", report)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			logs, err := srv.engine.QueryLogs(ctx, storage.LogQuery{Limit: 20})
			if err != nil {
				t.Fatalf("QueryLogs: %v", err)
			}
			if len(logs) == 0 {
				t.Fatal("expected ingested logs")
			}
			if logs[0].TraceID.IsZero() {
				t.Fatal("ingested log missing trace id")
			}

			spans, err := srv.engine.QuerySpans(ctx, storage.SpanQuery{Limit: 20})
			if err != nil {
				t.Fatalf("QuerySpans: %v", err)
			}
			if len(spans) == 0 {
				t.Fatal("expected ingested spans")
			}

			traceSpans, err := srv.engine.GetTrace(ctx, spans[0].TraceID)
			if err != nil {
				t.Fatalf("GetTrace: %v", err)
			}
			if len(traceSpans) < 2 {
				t.Fatalf("trace spans = %d", len(traceSpans))
			}
			wf := trace.BuildWaterfall(traceSpans)
			if wf.SpanCount != len(traceSpans) {
				t.Fatalf("waterfall spans = %d, want %d", wf.SpanCount, len(traceSpans))
			}
			if len(wf.Roots) == 0 {
				t.Fatal("waterfall missing roots")
			}
		})
	}
}

func TestRunHonorsContextCancellation(t *testing.T) {
	srv := startTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan Report, 1)
	go func() {
		report, err := Run(ctx, Config{
			Protocol:   ProtocolHTTP,
			TargetHTTP: srv.httpURL,
			Workers:    2,
			Duration:   0,
			BatchSize:  1,
			Seed:       5,
		})
		if err != nil {
			t.Errorf("Run: %v", err)
		}
		done <- report
	}()

	time.Sleep(150 * time.Millisecond)
	cancel()

	select {
	case report := <-done:
		if report.Elapsed <= 0 {
			t.Fatalf("elapsed = %s", report.Elapsed)
		}
		if report.FormatSummary() == "" {
			t.Fatal("expected summary after cancellation")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}

func TestRunRaceWorkers(t *testing.T) {
	srv := startTestServer(t)
	var wg sync.WaitGroup
	wg.Add(2)
	errCh := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func(seed int64) {
			defer wg.Done()
			_, err := Run(context.Background(), Config{
				Protocol:   ProtocolOTLPHTTP,
				TargetHTTP: srv.httpURL,
				Workers:    3,
				Duration:   200 * time.Millisecond,
				BatchSize:  1,
				Seed:       seed,
			})
			errCh <- err
		}(int64(i + 1))
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	}

	logs, err := srv.engine.QueryLogs(context.Background(), storage.LogQuery{Service: "api-gateway", Limit: 5})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) == 0 {
		t.Fatal("expected gateway logs")
	}
}

func TestIngestedErrorLogsMatchTrace(t *testing.T) {
	srv := startTestServer(t)
	report, err := Run(context.Background(), Config{
		Protocol:   ProtocolHTTP,
		TargetHTTP: srv.httpURL,
		Workers:    1,
		Duration:   200 * time.Millisecond,
		BatchSize:  2,
		ErrorRate:  1,
		Seed:       21,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if report.Traces == 0 {
		t.Fatal("expected traces")
	}

	minError := model.SeverityError
	logs, err := srv.engine.QueryLogs(context.Background(), storage.LogQuery{MinSeverity: &minError, Limit: 10})
	if err != nil {
		t.Fatalf("QueryLogs: %v", err)
	}
	if len(logs) == 0 {
		t.Fatal("expected error logs")
	}
	if logs[0].TraceID.IsZero() || logs[0].SpanID.IsZero() {
		t.Fatal("error log missing trace context")
	}
}
