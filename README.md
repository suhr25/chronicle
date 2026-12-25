# Chronicle

Chronicle is a high-performance, single-binary Log & Trace Observability Engine written in Go. It is designed to ingest, store, and query logs and traces from a single process with a small operational footprint.

## Architecture

Chronicle is organized as a modular Go binary:

- **CLI (`cmd/chronicle`)** — process entrypoint with `serve`, `bench`, and `version` commands.
- **Configuration (`internal/config`)** — typed settings loaded from defaults, YAML, `CHRONICLE_*` environment variables, and CLI flags.
- **Logging (`internal/logging`)** — structured `log/slog` output in JSON or text.
- **Application runtime (`internal/app`)** — component lifecycle (`Start`/`Stop`) and graceful shutdown on `SIGINT`/`SIGTERM`.
- **Data model (`internal/model`)** — log entries, spans, identifiers, severity, and canonical labels.
- **Binary codec (`internal/codec`)** — versioned log/span encoding and CRC32C-framed records for WAL and disk storage.
- **Write-ahead log (`internal/wal`)** — crash-safe segmented WAL with rotation, sync policies, and torn-tail recovery.
- **Memtable (`internal/memtable`)** — sharded in-memory write buffer with freeze/snapshot rotation and in-memory queries.
- **Columnar blocks (`internal/block`)** — immutable, time-partitioned on-disk blocks with zstd compression, chunk pruning, and trace lookup.
- **Inverted index (`internal/index`)** — label and token postings with delta-varint compression, checksummed persistence, and matcher queries.
- **Storage engine (`internal/storage`)** — WAL, memtable, and block coordinator with background flush, crash recovery, and unified log/trace queries.
- **Compaction (`internal/compaction`)** — background block merging and TTL retention that preserve query results and WAL recovery LSNs.
- **Ingest (`internal/ingest`)** — HTTP JSON/NDJSON log and span ingestion with gzip/zstd decoding, payload caps, rate limiting, and bounded-queue backpressure.
- **OTLP (`internal/otlp`)** — OpenTelemetry HTTP and gRPC receivers that translate OTLP logs and traces into the ingest pipeline.
- **Query language (`internal/cql`)** — Chronicle Query Language lexer and parser for log and span filters plus aggregate pipelines.
- **Query execution (`internal/query`)** — CQL planner, predicate pushdown, AST evaluation, pipeline aggregations, and time-range block pruning.
- **Trace assembly (`internal/trace`)** — waterfall trees, critical-path metrics, and service dependency graphs built from stored spans.
- **Query HTTP API (`internal/api`)** — CQL query, cursor pagination, trace waterfall, service, and telemetry endpoints with CORS for browser clients.
- **Live tail (`internal/tail`)** — fan-out broker with CQL-filtered SSE (`GET /v1/tail`) and WebSocket (`GET /v1/tail/ws`) streams fed by the ingest pipeline.
- **Alerting (`internal/alert`)** — CQL alerting rules with pending/firing/resolved state, cooldown, HMAC-signed webhooks, and `/v1/alerts` HTTP endpoints.
- **Metrics (`internal/metrics`)** — Prometheus self-metrics, component-aware `/healthz` and `/readyz` probes, and optional pprof handlers.
- **Web UI (`internal/ui`)** — embedded dark-mode dashboard served from the Chronicle binary at `/`, with Log Explorer, Live Tail, Trace Waterfall, Service Map, and Alerts views.
- **Load generator (`internal/loadgen`)** — correlated e-commerce traces and logs exported over JSON HTTP, OTLP/HTTP, or OTLP/gRPC, with throughput and latency reports.
- **Version metadata (`internal/version`)** — build information injected at compile time.

The current runtime opens the storage engine, starts the ingest pipeline, and serves `/` (embedded Web UI), `/healthz`, `/readyz`, `/metrics`, `POST /v1/logs`, `POST /v1/spans`, `POST /v1/otlp/logs`, `POST /v1/otlp/traces`, `POST /v1/traces`, `GET`/`POST /v1/query`, `GET /v1/traces/{trace_id}`, `GET /v1/services`, `GET /v1/services/graph`, `GET /v1/stats`, `GET /v1/tail`, `GET /v1/tail/ws`, and `/v1/alerts` rule and history routes. `/debug/pprof/` is mounted only when pprof is enabled. OTLP/gRPC listens on `:4317` by default. Durable writes land in the WAL and are buffered in the memtable before columnar flush. After `chronicle serve`, open `http://localhost:8080/` to use the dashboard.

```
 clients ──► HTTP / gRPC ──► ingest ──► WAL + storage ──► query
                  │
                  └── chronicle serve
```

## Quickstart

Requirements: Go 1.22 or newer.

```bash
# Build
make build

# Run tests
make test
make test-race

# Static checks
make vet
make lint

# Start the server with the sample config
./bin/chronicle serve --config configs/chronicle.example.yaml

# Print build metadata
./bin/chronicle version

# Drive the dashboard with correlated demo traffic
./bin/chronicle bench --protocol http --url http://localhost:8080 --duration 15s
```

Useful `serve` flags:

| Flag | Description |
| --- | --- |
| `--config` | Path to a YAML configuration file |
| `--http-addr` | HTTP listen address |
| `--grpc-addr` | gRPC listen address |
| `--data-dir` | Storage data directory |
| `--log-level` | `debug`, `info`, `warn`, or `error` |
| `--log-format` | `json` or `text` |
| `--pprof` | Enable `/debug/pprof/` handlers (off by default) |

Configuration precedence, from lowest to highest: built-in defaults, YAML file, `CHRONICLE_*` environment variables, CLI flags.

## Query language

CQL filters logs and spans with label matchers, comparisons, and full-text predicates, then optionally applies pipeline stages:

```
logs service="api" severity>=error ~"timeout" | count by (service)
spans duration>200ms status=error | p99(duration) by (service)
```

Adjacent predicates combine with implicit `AND`. Keywords are case-insensitive.

PR 12 adds `internal/query`, which plans those statements, pushes safe label, regex, severity, and text predicates into storage, evaluates the remaining AST, and runs `count`, `rate`, field aggregations, `top`, `sort`, and `limit`.

PR 13 adds `internal/trace`, which assembles stored spans into start-time-ordered waterfall trees with self-time, critical-path, orphan, cycle, and clock-skew metrics, and infers service dependency graphs with per-node and per-edge latency percentiles.

PR 14 adds `internal/api`, which serves `GET`/`POST /v1/query` with CQL, time bounds, and cursor pagination, plus `GET /v1/traces/{trace_id}`, `GET /v1/services`, `GET /v1/services/graph`, and `GET /v1/stats`.

PR 15 adds `internal/tail`, which fans accepted logs and spans out to live subscribers. `GET /v1/tail` streams Server-Sent Events and `GET /v1/tail/ws` upgrades to a WebSocket. Both accept an optional CQL filter and a `target` of `logs`, `spans`, or `all`. Slow consumers never stall ingestion: overflow is counted and dropped.

PR 16 adds `internal/alert`, which stores CQL alerting rules, evaluates them on a schedule against the query engine, tracks pending/firing/resolved state per group, and delivers HMAC-signed webhook notifications. Rules persist in `rules.json` under the data directory. HTTP routes cover rule CRUD, on-demand evaluation, active alerts, and transition history. JSON responses omit webhook secrets.

PR 17 adds `internal/metrics`, which scrapes Prometheus text metrics for HTTP, storage, ingest, live tail, alerting, and the Go runtime. `/healthz` reports process liveness, `/readyz` runs component checks and returns 503 while draining or when a check fails, and `/debug/pprof/` mounts only when `enable_pprof`, `CHRONICLE_ENABLE_PPROF`, or `--pprof` is set.

PR 18 adds `internal/ui`, which embeds a self-contained dark-mode dashboard in the Chronicle binary with `embed.FS`. Opening `/` loads Log Explorer, Live Tail, Trace Waterfall, Service Map, and Alerts views that call the existing `/v1` APIs. Static assets are served from the same process with no external CDN or Node build step.

PR 19 adds `internal/loadgen` and `chronicle bench`, which emit correlated multi-span traces and trace-linked logs for a multi-service e-commerce topology. The generator can export JSON batches to `/v1/logs` and `/v1/spans`, OTLP protobuf to `/v1/otlp/logs` and `/v1/otlp/traces`, or OTLP/gRPC on `:4317`. `chronicle bench` prints a throughput and latency summary, supports `--json`, and still reports results after `SIGINT`/`SIGTERM`.

## License


MIT. See [LICENSE](LICENSE).
