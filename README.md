# Chronicle

Chronicle is a single-binary, zero-dependency Log & Trace Observability Engine written in Go. One process ingests JSON and OpenTelemetry traffic, stores logs and spans in a crash-safe columnar engine, evaluates Chronicle Query Language (CQL), assembles trace waterfalls and service maps, streams live tail, fires alerts, and serves an embedded dashboard plus Prometheus metrics.

Chronicle exists so a team can run production-shaped observability without a fleet of collectors, indexes, and sidecar databases. Build the binary, point OTLP exporters at `:4317`, and open `http://localhost:8080`.

## Architecture

```
  JSON / NDJSON clients          OpenTelemetry SDKs / collectors
           |                                  |
           |  POST /v1/logs,/v1/spans         |  OTLP/HTTP :8080
           |                                  |  OTLP/gRPC :4317
           +----------------+-----------------+
                            |
                            v
                   +------------------+
                   | Ingest pipeline  |
                   | gzip/zstd, caps, |
                   | rate limit, queue|
                   +--------+---------+
                            |
                            v
              +-------------+--------------+
              | WAL  +  sharded memtable   |
              +-------------+--------------+
                            |
                            v
     +----------------------+-----------------------+
     | Columnar zstd blocks | inverted index        |
     | background compaction| TTL retention         |
     +----------+-----------+-----------+-----------+
                |                       |
                v                       v
        CQL planner/engine      trace waterfall
        aggregations            service graph
                |                       |
                +-----------+-----------+
                            |
          +-----------------+------------------+
          | live tail SSE/WS | alerting engine |
          +-----------------+------------------+
                            |
                            v
              Embedded Web UI  +  /metrics
              /healthz /readyz    Prometheus
```

Writes land in the WAL, buffer in the memtable, flush into immutable zstd blocks, and stay queryable through CQL, the HTTP API, and the dashboard.

## Core capabilities

| Area | What Chronicle provides |
| --- | --- |
| **Storage engine** | Segmented WAL with `always` / `batch` / `none` fsync, sharded memtable, columnar zstd blocks, inverted index, compaction, and TTL retention. |
| **Ingestion** | `POST /v1/logs` and `POST /v1/spans` accept JSON/NDJSON with gzip or zstd bodies, payload caps, batch limits, rate limiting, and bounded-queue backpressure. |
| **OTLP** | OTLP/HTTP on the main HTTP port and OTLP/gRPC on `:4317` for logs and traces, including gzip. |
| **CQL** | Label matchers, comparisons, regex, full-text search, boolean composition, and aggregate pipelines. |
| **Tracing & service map** | Waterfall trees with self-time and critical path, plus a service dependency graph with latency percentiles. |
| **Live tail** | CQL-filtered Server-Sent Events and WebSocket streams. Slow consumers drop overflow instead of stalling ingest. |
| **Alerting** | CQL rules with pending/firing/resolved state, cooldown, HMAC-signed webhooks, and `/v1/alerts` APIs. Rules persist in `rules.json` under the data directory. |
| **Metrics & probes** | Prometheus text at `/metrics`, liveness at `/healthz`, readiness at `/readyz`, optional `/debug/pprof/`. |
| **Embedded Web UI** | Dark-mode dashboard at `/` with Log Explorer, Live Tail, Trace Waterfall, Service Map, and Alerts. Assets ship inside the binary. |
| **Load generator** | `chronicle bench` emits correlated multi-service traces and logs over JSON HTTP, OTLP/HTTP, or OTLP/gRPC. |

## Quickstart

### Local binary

Requirements: Go 1.22 or newer.

```bash
git clone https://github.com/suhr25/chronicle.git
cd chronicle

make build
./bin/chronicle serve --config configs/chronicle.example.yaml
```

In a second terminal, generate correlated demo traffic:

```bash
./bin/chronicle bench --protocol http --url http://localhost:8080 --duration 15s
```

Open the dashboard at [http://localhost:8080](http://localhost:8080). Print build metadata with `./bin/chronicle version`.

Useful development targets:

```bash
make test        # go test ./...
make race        # go test -race ./...
make lint        # golangci-lint run ./...
make bench       # loadgen microbenchmarks
make demo-load   # 15s of HTTP demo traffic against localhost:8080
```

### One-command Docker Compose demo

Requirements: Docker Engine with Compose v2.

```bash
docker compose up --build
```

Or `make docker-up` to start the stack in the background.

| URL | Service |
| --- | --- |
| [http://localhost:8080](http://localhost:8080) | Chronicle dashboard, HTTP API, OTLP/HTTP, live tail, metrics |
| `localhost:4317` | OTLP/gRPC |
| [http://localhost:9090](http://localhost:9090) | Prometheus scraping `chronicle:8080/metrics` every 5s |

The `loadgen` service waits until Chronicle reports ready, then exports OTLP/gRPC traffic at 25 traces/s. The dashboard fills with live logs, trace waterfalls, and the service map immediately. Persistent data lives in the `chronicle-data` volume at `/var/lib/chronicle`. Stop the stack with `docker compose down` or `make docker-down`.

## CQL cheat sheet

A query starts with an optional target (`logs` or `spans`), then filters, then optional pipeline stages separated by `|`. Keywords are case-insensitive. Adjacent predicates combine with implicit `AND`.

```
logs service="api" severity>=error ~"timeout" | count by (service)
spans duration>200ms status=error | p99(duration) by (service)
```

### Filters

| Syntax | Meaning |
| --- | --- |
| `service="api"` | Label equality |
| `service!="api"` | Label inequality |
| `service=~"api-.*"` | Label regex match |
| `service!~"canary-.*"` | Label regex exclusion |
| `severity>=error` | Ordered comparison (`>`, `>=`, `<`, `<=`) |
| `duration>200ms` | Duration comparison (`ns`, `us`, `ms`, `s`, `m`, `h`, `d`) |
| `status=error` | Span status (`unset`, `ok`, `error`) |
| `~"timeout"` | Full-text match on the record body/name tokens |
| `!"health"` | Negated full-text match |
| `"timeout"` | Bare string, equivalent to `~"timeout"` |
| `has(trace_id)` | Field or label is present |
| `and` / `or` / `not` | Boolean composition; parentheses group expressions |

Severity names: `trace`, `debug`, `info`, `warn` (`warning`), `error`, `fatal`.

### Pipeline stages

| Stage | Example |
| --- | --- |
| `count` | `logs \| count by (service)` |
| `rate` | `logs \| rate(5m) by (service)` |
| `sum` / `avg` / `min` / `max` | `spans \| avg(duration) by (service)` |
| `p50` / `p90` / `p95` / `p99` | `spans \| p99(duration) by (service, operation)` |
| `by` | Groups an aggregate: `count by (service, env)` |
| `top` | `spans \| top 5 by (service)` |
| `sort` | `\| sort duration desc` or `\| sort asc` |
| `limit` | `\| limit 20` |

`rate` requires a positive window such as `rate(5m)`. Field aggregations require a field name in parentheses. `top N by (label)` keeps the N most frequent label values.

## HTTP & OTLP API

HTTP listens on `:8080` by default. OTLP/gRPC listens on `:4317` when `otlp.grpc_enabled` is true.

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/` | Embedded dashboard |
| `GET` | `/healthz` | Liveness probe |
| `GET` | `/readyz` | Readiness probe; `503` while draining or when a component check fails |
| `GET` | `/metrics` | Prometheus metrics |
| `POST` | `/v1/logs` | Ingest JSON/NDJSON logs |
| `POST` | `/v1/spans` | Ingest JSON/NDJSON spans |
| `POST` | `/v1/otlp/logs` | OTLP/HTTP log export (`application/x-protobuf` or JSON) |
| `POST` | `/v1/otlp/traces` | OTLP/HTTP trace export |
| `POST` | `/v1/traces` | Alias of OTLP/HTTP trace export |
| `GET`, `POST` | `/v1/query` | Run CQL with `query`/`q`, `target`, `start`, `end`, `limit`, `cursor` |
| `GET` | `/v1/traces/{trace_id}` | Trace waterfall |
| `GET` | `/v1/services` | Service list for a time window (`start`, `end`) |
| `GET` | `/v1/services/graph` | Service dependency graph (`start`, `end`) |
| `GET` | `/v1/stats` | Storage and ingest telemetry |
| `GET` | `/v1/tail` | Live tail over Server-Sent Events (`query`/`q`, `target=logs\|spans\|all`) |
| `GET` | `/v1/tail/ws` | Live tail over WebSocket |
| `GET` | `/v1/alerts` | Active alerts |
| `GET` | `/v1/alerts/history` | Alert transition history |
| `GET` | `/v1/alerts/rules` | List alert rules (webhook secrets omitted) |
| `POST` | `/v1/alerts/rules` | Create an alert rule |
| `GET` | `/v1/alerts/rules/{id}` | Fetch one alert rule |
| `PUT` | `/v1/alerts/rules/{id}` | Replace an alert rule |
| `DELETE` | `/v1/alerts/rules/{id}` | Delete an alert rule |
| `POST` | `/v1/alerts/rules/{id}/evaluate` | Evaluate a rule immediately |
| | `/debug/pprof/` | Go pprof handlers, mounted only when pprof is enabled |

OTLP/gRPC implements the OpenTelemetry `LogsService.Export` and `TraceService.Export` RPCs.

Query windows accept RFC3339 timestamps, Unix seconds/millis/nanos, or lookbacks such as `15m`. The default query window is the last hour. Default page size is 100; the maximum is 1000.

## Benchmarks

Measured with:

```bash
go test -bench=. -benchtime=250ms ./internal/loadgen
```

| Benchmark | Time / op | Bytes / op | Allocs / op |
| --- | ---: | ---: | ---: |
| `BenchmarkIngestHTTPJSON` | 21.74 ms | 662195 | 5595 |
| `BenchmarkIngestOTLPHTTP` | 20.05 ms | 423080 | 4677 |
| `BenchmarkIngestOTLPGRPC` | 19.57 ms | 394332 | 4870 |
| `BenchmarkQueryFilterAndAggregate` | 0.643 ms | 256576 | 1764 |
| `BenchmarkTraceWaterfallAssembly` | 55.6 µs | 27675 | 194 |

Each ingest benchmark generates one correlated e-commerce trace (spans plus trace-linked logs) and exports both signals to an in-process Chronicle ingest and storage stack. That test server uses a 10 ms ingest flush interval, so the ingest timings include generation, transport, and flush wait. The query benchmark runs `logs service="api-gateway" env="prod" | count by (service)` against seeded data. The waterfall benchmark rebuilds one stored trace.

Hardware and toolchain: Go 1.22.2, linux/amd64, Intel Xeon, 4 vCPU. Numbers vary with CPU, disk, and background load; re-run `make bench` on the target machine for local figures.

## Configuration

Precedence, from lowest to highest: built-in defaults, YAML file, `CHRONICLE_*` environment variables, CLI flags. Sample files: [`configs/chronicle.example.yaml`](configs/chronicle.example.yaml) for local runs and [`deploy/chronicle.yaml`](deploy/chronicle.yaml) for containers.

### CLI

```
chronicle serve [flags]
chronicle bench [flags]
chronicle version
```

**`serve` flags**

| Flag | Description |
| --- | --- |
| `--config` | Path to a YAML configuration file |
| `--http-addr` | HTTP listen address (`server.http_addr`) |
| `--grpc-addr` | Value stored as `server.grpc_addr` (must differ from the HTTP and OTLP listen addresses) |
| `--data-dir` | Storage data directory |
| `--log-level` | `debug`, `info`, `warn`, or `error` |
| `--log-format` | `json` or `text` |
| `--pprof` | Enable `/debug/pprof/` handlers |

OTLP/gRPC binds `otlp.grpc_addr` (default `:4317`). Override it in YAML or with `CHRONICLE_OTLP_GRPC_ADDR`.

**`bench` flags**

| Flag | Default | Description |
| --- | --- | --- |
| `--protocol` | `http` | `http`, `otlp-http`, or `otlp-grpc` |
| `--url` | `http://localhost:8080` | Chronicle HTTP base URL |
| `--grpc-addr` | `localhost:4317` | OTLP/gRPC target |
| `--duration` | `10s` | How long to generate traffic |
| `--rate` | `0` | Traces per second (`0` = max throughput) |
| `--workers` | `4` | Concurrent export workers |
| `--batch-size` | `8` | Traces per export batch |
| `--error-rate` | `0.02` | Fraction of traces that fail |
| `--json` | `false` | Print the summary report as JSON |
| `--seed` | `0` | Deterministic RNG seed (`0` = random) |
| `--gzip` | `false` | Gzip-compress HTTP request bodies |

### YAML keys and environment variables

Fully qualified `CHRONICLE_*` keys win over the short aliases.

| YAML key | Environment variable | Default |
| --- | --- | --- |
| `server.http_addr` | `CHRONICLE_SERVER_HTTP_ADDR`, `CHRONICLE_HTTP_ADDR` | `:8080` |
| `server.grpc_addr` | `CHRONICLE_SERVER_GRPC_ADDR`, `CHRONICLE_GRPC_ADDR` | `:9090` |
| `server.read_timeout` | `CHRONICLE_SERVER_READ_TIMEOUT` | `15s` |
| `server.write_timeout` | `CHRONICLE_SERVER_WRITE_TIMEOUT` | `15s` |
| `server.idle_timeout` | `CHRONICLE_SERVER_IDLE_TIMEOUT` | `60s` |
| `server.shutdown_timeout` | `CHRONICLE_SERVER_SHUTDOWN_TIMEOUT` | `30s` |
| `server.enable_pprof` | `CHRONICLE_SERVER_ENABLE_PPROF`, `CHRONICLE_ENABLE_PPROF` | `false` |
| `storage.data_dir` | `CHRONICLE_STORAGE_DATA_DIR`, `CHRONICLE_DATA_DIR` | `./data` |
| `storage.wal_sync_mode` | `CHRONICLE_STORAGE_WAL_SYNC_MODE` | `batch` |
| `storage.memtable_size` | `CHRONICLE_STORAGE_MEMTABLE_SIZE` | `64MiB` |
| `storage.retention` | `CHRONICLE_STORAGE_RETENTION` | `168h` |
| `storage.compaction_interval` | `CHRONICLE_STORAGE_COMPACTION_INTERVAL` | `5m` |
| `storage.compaction_min_blocks` | `CHRONICLE_STORAGE_COMPACTION_MIN_BLOCKS` | `2` |
| `storage.compaction_max_blocks` | `CHRONICLE_STORAGE_COMPACTION_MAX_BLOCKS` | `8` |
| `storage.compaction_target_bytes` | `CHRONICLE_STORAGE_COMPACTION_TARGET_BYTES` | `64MiB` |
| `storage.compaction_max_span` | `CHRONICLE_STORAGE_COMPACTION_MAX_SPAN` | `24h` |
| `ingest.max_body_bytes` | `CHRONICLE_INGEST_MAX_BODY_BYTES` | `4MiB` |
| `ingest.max_batch_size` | `CHRONICLE_INGEST_MAX_BATCH_SIZE` | `1000` |
| `ingest.queue_capacity` | `CHRONICLE_INGEST_QUEUE_CAPACITY` | `10000` |
| `ingest.queue_depth` | `CHRONICLE_INGEST_QUEUE_DEPTH` | alias of `queue_capacity` |
| `ingest.rate_limit_per_sec` | `CHRONICLE_INGEST_RATE_LIMIT_PER_SEC` | `0` (disabled) |
| `ingest.rate_limit` | `CHRONICLE_INGEST_RATE_LIMIT` | alias of `rate_limit_per_sec` |
| `ingest.rate_limit_burst` | `CHRONICLE_INGEST_RATE_LIMIT_BURST` | `0` |
| `ingest.flush_interval` | `CHRONICLE_INGEST_FLUSH_INTERVAL` | `50ms` |
| `otlp.grpc_addr` | `CHRONICLE_OTLP_GRPC_ADDR` | `:4317` |
| `otlp.grpc_enabled` | `CHRONICLE_OTLP_GRPC_ENABLED` | `true` |
| `otlp.max_recv_msg_bytes` | `CHRONICLE_OTLP_MAX_RECV_MSG_BYTES` | `4MiB` |
| `logging.level` | `CHRONICLE_LOGGING_LEVEL`, `CHRONICLE_LOG_LEVEL` | `info` |
| `logging.format` | `CHRONICLE_LOGGING_FORMAT`, `CHRONICLE_LOG_FORMAT` | `json` |

Byte sizes accept integers or strings such as `64MiB`, `64MB`, and `1GiB`. Durations use Go syntax (`15s`, `5m`, `168h`).

The container image defaults `CHRONICLE_STORAGE_DATA_DIR` to `/var/lib/chronicle` and runs as the unprivileged `chronicle` user.

## Project layout

```
cmd/chronicle/          CLI entrypoint: serve, bench, version
internal/alert/         CQL alerting rules, state machine, webhooks
internal/api/           Query, trace, service, and stats HTTP API
internal/app/           Process lifecycle and component wiring
internal/block/         Columnar zstd blocks
internal/codec/         Binary log/span codec and CRC32C frames
internal/compaction/    Block merge planner and TTL retention
internal/config/        YAML, environment, and flag configuration
internal/cql/           Chronicle Query Language lexer and parser
internal/index/         Inverted index and postings
internal/ingest/        HTTP JSON ingest pipeline
internal/loadgen/       Correlated trace/log generator
internal/logging/       Structured process logs
internal/memtable/      Sharded in-memory write buffer
internal/metrics/       Prometheus registry, health probes, pprof
internal/model/         Logs, spans, identifiers, labels
internal/otlp/          OTLP/HTTP and OTLP/gRPC receivers
internal/query/         CQL planner and execution engine
internal/storage/       WAL, memtable, and block coordinator
internal/tail/          Live-tail broker, SSE, and WebSocket
internal/trace/         Waterfall assembly and service graph
internal/ui/            Embedded dashboard assets
internal/version/       Build metadata
internal/wal/           Write-ahead log
configs/                Local sample configuration
deploy/                 Container config and Prometheus scrape file
```

## License

MIT. See [LICENSE](LICENSE).
