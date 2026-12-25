// Package main is the Chronicle process entrypoint.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/suhr25/chronicle/internal/app"
	"github.com/suhr25/chronicle/internal/config"
	"github.com/suhr25/chronicle/internal/logging"
	"github.com/suhr25/chronicle/internal/version"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}

	switch args[0] {
	case "serve":
		return runServe(args[1:], stdout, stderr)
	case "bench":
		return runBench(args[1:], stdout, stderr)
	case "version", "-v", "--version":
		writef(stdout, "%s\n", version.String())
		return 0
	case "help", "-h", "--help":
		printUsage(stdout)
		return 0
	default:
		writef(stderr, "unknown command %q\n\n", args[0])
		printUsage(stderr)
		return 2
	}
}

func runServe(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)

	configPath := fs.String("config", "", "path to YAML configuration file")
	httpAddr := fs.String("http-addr", "", "HTTP listen address")
	grpcAddr := fs.String("grpc-addr", "", "gRPC listen address")
	dataDir := fs.String("data-dir", "", "storage data directory")
	logLevel := fs.String("log-level", "", "log level: debug, info, warn, error")
	logFormat := fs.String("log-format", "", "log format: json, text")
	enablePprof := fs.Bool("pprof", false, "enable /debug/pprof handlers")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		writef(stderr, "serve: unexpected argument %q\n", fs.Arg(0))
		return 2
	}

	overrides := config.Overrides{}
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "http-addr":
			overrides.HTTPAddr = httpAddr
		case "grpc-addr":
			overrides.GRPCAddr = grpcAddr
		case "data-dir":
			overrides.DataDir = dataDir
		case "log-level":
			overrides.LogLevel = logLevel
		case "log-format":
			overrides.LogFormat = logFormat
		case "pprof":
			overrides.EnablePprof = enablePprof
		}
	})

	cfg, err := config.Load(*configPath, overrides)
	if err != nil {
		writef(stderr, "chronicle: %v\n", err)
		return 1
	}

	logger, err := logging.New(cfg.Logging.Level, cfg.Logging.Format, stderr)
	if err != nil {
		writef(stderr, "chronicle: %v\n", err)
		return 1
	}

	store := app.NewStorage(cfg.Storage)
	httpServer := app.NewHTTPServer(cfg.Server, logger)
	ing := app.NewIngest(cfg.Ingest, store, httpServer, logger)
	liveTail := app.NewTail(ing, httpServer, logger)
	otlpRecv := app.NewOTLP(cfg.OTLP, ing, httpServer, logger)
	queryAPI := app.NewQuery(store, ing, httpServer, logger)
	alerts := app.NewAlert(cfg.Storage, store, httpServer, logger)
	obs := app.NewMetrics(store, ing, liveTail, alerts, httpServer, logger)
	runner := app.New(cfg, logger, []app.Component{store, ing, liveTail, otlpRecv, queryAPI, alerts, obs, httpServer})
	if err := runner.Run(context.Background()); err != nil {
		logger.Error("chronicle exited with error", "error", err)
		return 1
	}

	writef(stdout, "chronicle stopped\n")
	return 0
}

func printUsage(w io.Writer) {
	usage := strings.TrimSpace(`
Chronicle is a single-binary Log & Trace Observability Engine.

Usage:
  chronicle <command> [flags]

Commands:
  serve      Start the Chronicle server
  bench      Generate correlated traces and logs against a Chronicle target
  version    Print build metadata
  help       Show this help text

Serve flags:
  --config       Path to YAML configuration file
  --http-addr    HTTP listen address
  --grpc-addr    gRPC listen address
  --data-dir     Storage data directory
  --log-level    Log level: debug, info, warn, error
  --log-format   Log format: json, text
  --pprof        Enable /debug/pprof profiling handlers

Bench flags:
  --protocol     Export protocol: http, otlp-http, otlp-grpc
  --url          Chronicle HTTP base URL
  --grpc-addr    OTLP gRPC target address
  --duration     How long to generate traffic
  --rate         Traces per second (0 = max throughput)
  --workers      Concurrent export workers
  --batch-size   Traces per export batch
  --error-rate   Fraction of traces that fail
  --json         Print the summary report as JSON
`)
	writef(w, "%s\n", usage)
}

func writef(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}
