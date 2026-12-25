package loadgen

import (
	"context"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/query"
	"github.com/suhr25/chronicle/internal/trace"
)

func BenchmarkIngestHTTPJSON(b *testing.B) {
	benchmarkIngest(b, ProtocolHTTP)
}

func BenchmarkIngestOTLPHTTP(b *testing.B) {
	benchmarkIngest(b, ProtocolOTLPHTTP)
}

func BenchmarkIngestOTLPGRPC(b *testing.B) {
	benchmarkIngest(b, ProtocolOTLPGRPC)
}

func BenchmarkQueryFilterAndAggregate(b *testing.B) {
	srv := startTestServer(b)
	seedTraffic(b, srv, ProtocolHTTP, 8)

	qe := query.New(srv.engine, query.Options{DefaultLimit: 1000})
	req := query.Request{Query: `logs service="api-gateway" env="prod" | count by (service)`, Limit: 100}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := qe.Execute(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTraceWaterfallAssembly(b *testing.B) {
	srv := startTestServer(b)
	ids := seedTraffic(b, srv, ProtocolHTTP, 8)
	if len(ids) == 0 {
		b.Fatal("no traces ingested")
	}

	svc := trace.New(srv.engine)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := ids[i%len(ids)]
		wf, err := svc.GetTrace(ctx, id)
		if err != nil {
			b.Fatal(err)
		}
		if wf.SpanCount == 0 {
			b.Fatal("empty waterfall")
		}
	}
}

func benchmarkIngest(b *testing.B, protocol Protocol) {
	b.Helper()
	srv := startTestServer(b)
	cfg := Config{
		Protocol:   protocol,
		TargetHTTP: srv.httpURL,
		TargetGRPC: srv.grpcAddr,
		Workers:    1,
		BatchSize:  1,
		ErrorRate:  0,
		Seed:       1,
	}
	runner, err := New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	exp, err := newExporter(runner.Config())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = exp.Close() })

	rng := newRand(1, 0)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch, genErr := GenerateBatch(rng, runner.Config(), time.Now())
		if genErr != nil {
			b.Fatal(genErr)
		}
		if _, sendErr := exp.exportLogs(ctx, batch.Logs); sendErr != nil {
			b.Fatal(sendErr)
		}
		if _, sendErr := exp.exportSpans(ctx, batch.Spans); sendErr != nil {
			b.Fatal(sendErr)
		}
	}
}
