package loadgen

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/ingest"
	"github.com/suhr25/chronicle/internal/model"
	"github.com/suhr25/chronicle/internal/otlp"
	"github.com/suhr25/chronicle/internal/storage"
)

type testServer struct {
	httpURL  string
	grpcAddr string
	engine   *storage.Engine
}

func startTestServer(t testing.TB) *testServer {
	t.Helper()

	eng, err := storage.Open(storage.Config{
		DataDir:        t.TempDir(),
		FlushThreshold: 64 << 20,
		FlushInterval:  -1,
		WALSyncMode:    storage.WALSyncNone,
		ShardCount:     4,
		FlushOnClose:   storage.Bool(true),
	})
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })

	ing, err := ingest.New(ingest.Config{FlushInterval: 10 * time.Millisecond, MaxBatchSize: 1000}, eng)
	if err != nil {
		t.Fatalf("ingest.New: %v", err)
	}
	ing.Start()
	t.Cleanup(func() { _ = ing.Close(context.Background()) })

	mux := http.NewServeMux()
	ing.Register(mux)
	otlp.NewReceiver(ing).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	grpcSrv := otlp.NewGRPCServer(otlp.GRPCConfig{Addr: "127.0.0.1:0"}, ing, nil)
	if err := grpcSrv.Start(); err != nil {
		t.Fatalf("grpc Start: %v", err)
	}
	t.Cleanup(func() { _ = grpcSrv.Stop(context.Background()) })

	return &testServer{
		httpURL:  srv.URL,
		grpcAddr: grpcSrv.Addr(),
		engine:   eng,
	}
}

func seedTraffic(tb testing.TB, srv *testServer, protocol Protocol, batches int) []model.TraceID {
	tb.Helper()
	cfg := Config{
		Protocol:   protocol,
		TargetHTTP: srv.httpURL,
		TargetGRPC: srv.grpcAddr,
		Workers:    1,
		BatchSize:  1,
		ErrorRate:  0,
		Seed:       1,
	}
	normalized, err := cfg.withDefaults()
	if err != nil {
		tb.Fatal(err)
	}
	exp, err := newExporter(normalized)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = exp.Close() }()

	rng := newRand(1, 0)
	ids := make([]model.TraceID, 0, batches)
	ctx := context.Background()
	for i := 0; i < batches; i++ {
		batch, genErr := GenerateBatch(rng, normalized, time.Now())
		if genErr != nil {
			tb.Fatal(genErr)
		}
		if _, sendErr := exp.exportLogs(ctx, batch.Logs); sendErr != nil {
			tb.Fatal(sendErr)
		}
		if _, sendErr := exp.exportSpans(ctx, batch.Spans); sendErr != nil {
			tb.Fatal(sendErr)
		}
		ids = append(ids, batch.Traces...)
	}
	return ids
}
