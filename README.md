# Stratum OTel

A Go-based distributed observability collector featuring:

- **OTLP Ingestion** over gRPC (`:4317`) and HTTP (`:4318`, supporting protobuf, JSON, and gzip)
- **Distributed Consistent-Hash Routing** (SHA-256 ring with virtual nodes, health probes, and loop-safe peer forwarding)
- **Tail-Based Sampling Engine** (error, latency threshold, attribute/service rules, deterministic probabilistic, and token-bucket rate limit — hot-reloadable via API/UI)
- **Columnar Storage** powered by Apache Arrow & Parquet (Snappy/Gzip/uncompressed, time-partitioned segments, restart recovery, and Arrow IPC streaming export)
- **Federated Query Engine & Embedded UI** (`:8080`, zero external CDN dependencies) with Trace Waterfall, Metrics charts, Service RED & dependency graph, Cluster hash ring view, live Policy Editor, and Parquet segment downloads.

## Architecture

```text
OTLP gRPC (:4317) / HTTP (:4318)
            │
            ▼
   Consistent Hash Ring (by TraceID)
     ├── local spans ──► Tail-Based Sampler ──► Arrow Buffers ──► Parquet Segments
     └── remote spans ─► POST /internal/v1/forward/traces (loop-safe)

Query UI / API (:8080)
     └── Federated Query Engine (merges local + healthy peer results)
```

## Quickstart

Build the binaries:

```powershell
go build -o bin/collector.exe ./cmd/collector
go build -o bin/loadgen.exe ./cmd/loadgen
```

Run a single collector node:

```powershell
./bin/collector.exe --node-id=node-1 --data-dir=./data
```

Open `http://127.0.0.1:8080` and click **Generate Demo** to ingest sample multi-service traces and metrics through the live pipeline, or run the load generator:

```powershell
./bin/loadgen.exe --mode=grpc --otlp-grpc=127.0.0.1:4317 --rate=10 --duration=15s
```

Run a 3-node cluster with Docker Compose:

```bash
docker compose up --build
```

## Key API Endpoints

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/api/v1/traces` | Search traces across cluster |
| `GET` | `/api/v1/traces/{traceID}` | Full span waterfall detail |
| `GET` | `/api/v1/services` | Service RED metrics & dependency graph |
| `GET` | `/api/v1/metrics/names` | Metric catalog |
| `GET` | `/api/v1/metrics/query` | Bucketed time-series query |
| `GET` | `/api/v1/cluster/status` | Membership, hash ring tokens & forwarding counters |
| `GET` | `/api/v1/sampler/stats` | Tail-sampling funnel & policy hits |
| `PUT` | `/api/v1/sampler/policies` | Hot-reload tail-sampling policies |
| `GET` | `/api/v1/storage/stats` | Arrow buffer & Parquet segment inventory |
| `POST` | `/api/v1/storage/flush` | Flush sampler & write Parquet segments immediately |
| `GET` | `/api/v1/export/traces.arrow` | Stream traces in Apache Arrow IPC format |
| `GET` | `/api/v1/export/metrics.arrow` | Stream metrics in Apache Arrow IPC format |
| `GET` | `/api/v1/export/parquet?file=<rel>` | Download a Parquet segment file |
| `POST` | `/api/v1/demo/generate` | Emit synthetic traces & metrics |
| `GET` | `/internal/v1/health` | Peer health probe |
| `POST` | `/internal/v1/forward/traces` | Internal peer trace-span forwarding |
