package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/suhr25/chronicle/internal/loadgen"
)

type benchFlags struct {
	protocol  string
	url       string
	grpcAddr  string
	duration  time.Duration
	rate      float64
	workers   int
	batchSize int
	errorRate float64
	jsonOut   bool
	seed      int64
	gzip      bool
}

func runBench(args []string, stdout, stderr io.Writer) int {
	cfg, jsonOut, help, code := parseBenchFlags(args, stderr)
	if help {
		return 0
	}
	if code != 0 {
		return code
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	report, err := loadgen.Run(ctx, cfg)
	if err != nil {
		writef(stderr, "chronicle: %v\n", err)
		return 1
	}
	if jsonOut {
		payload, marshalErr := report.JSON()
		if marshalErr != nil {
			writef(stderr, "chronicle: %v\n", marshalErr)
			return 1
		}
		writef(stdout, "%s\n", payload)
		return 0
	}
	writef(stdout, "%s", report.FormatSummary())
	return 0
}

func parseBenchFlags(args []string, stderr io.Writer) (loadgen.Config, bool, bool, int) {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(stderr)

	flags := benchFlags{}
	fs.StringVar(&flags.protocol, "protocol", string(loadgen.ProtocolHTTP), "export protocol: http, otlp-http, otlp-grpc")
	fs.StringVar(&flags.url, "url", "http://localhost:8080", "Chronicle HTTP base URL")
	fs.StringVar(&flags.grpcAddr, "grpc-addr", "localhost:4317", "OTLP gRPC target address")
	fs.DurationVar(&flags.duration, "duration", 10*time.Second, "how long to generate traffic")
	fs.Float64Var(&flags.rate, "rate", 0, "traces per second (0 = max throughput)")
	fs.IntVar(&flags.workers, "workers", 4, "concurrent export workers")
	fs.IntVar(&flags.batchSize, "batch-size", 8, "traces per export batch")
	fs.Float64Var(&flags.errorRate, "error-rate", 0.02, "fraction of traces that fail")
	fs.BoolVar(&flags.jsonOut, "json", false, "print the summary report as JSON")
	fs.Int64Var(&flags.seed, "seed", 0, "deterministic RNG seed (0 = random)")
	fs.BoolVar(&flags.gzip, "gzip", false, "gzip-compress HTTP request bodies")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return loadgen.Config{}, false, true, 0
		}
		return loadgen.Config{}, false, false, 2
	}
	if fs.NArg() > 0 {
		writef(stderr, "bench: unexpected argument %q\n", fs.Arg(0))
		return loadgen.Config{}, false, false, 2
	}

	protocol, err := loadgen.ParseProtocol(flags.protocol)
	if err != nil {
		writef(stderr, "chronicle: %v\n", err)
		return loadgen.Config{}, false, false, 2
	}

	cfg := loadgen.Config{
		Protocol:   protocol,
		TargetHTTP: flags.url,
		TargetGRPC: flags.grpcAddr,
		Rate:       flags.rate,
		Workers:    flags.workers,
		Duration:   flags.duration,
		BatchSize:  flags.batchSize,
		ErrorRate:  flags.errorRate,
		Seed:       flags.seed,
		Gzip:       flags.gzip,
	}
	if _, err := loadgen.New(cfg); err != nil {
		writef(stderr, "chronicle: %v\n", err)
		return loadgen.Config{}, false, false, 2
	}
	return cfg, flags.jsonOut, false, 0
}
