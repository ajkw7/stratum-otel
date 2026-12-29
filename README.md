# Stratum OTel

Go OpenTelemetry collector with OTLP gRPC (`:4317`) and HTTP (`:4318`) ingestion of traces, metrics and logs, consistent-hash peer forwarding, tail-based sampling, Arrow/Parquet storage, and an embedded query UI (`:8080`).

## Quick start

```powershell
go build -o bin/collector.exe ./cmd/collector
go build -o bin/loadgen.exe ./cmd/loadgen
./bin/collector.exe --node-id=node-1 --data-dir=./data
```

Open `http://127.0.0.1:8080` or send synthetic traffic:

```powershell
./bin/loadgen.exe --mode=grpc --otlp-grpc=127.0.0.1:4317 --rate=10 --duration=15s
```

3-node cluster:

```bash
docker compose up --build
```

The cluster's ports are published on `127.0.0.1` only (UIs on 8080, 8081 and 8082).

## Kubernetes

The Helm chart in `charts/stratum-otel` runs a cluster of three nodes, each with a volume of its own. It needs Kubernetes 1.30 or later and a token:

```bash
kubectl create namespace observability
kubectl -n observability create secret generic stratum-token --from-literal=token="$(openssl rand -hex 32)"
helm install stratum-otel charts/stratum-otel -n observability --set auth.existingSecret=stratum-token
```

Clients send to `stratum-otel.observability.svc`, port 4317 or 4318. For the UI, run `kubectl -n observability port-forward service/stratum-otel 8080`.

- **Image:** the chart uses `ghcr.io/ajkw7/stratum-otel`, which the release workflow publishes. Until there is a release, build the image, push it to a registry of your own, and set `image.repository` and `image.tag`.
- **Number of nodes:** change it with `helm upgrade --set replicaCount=...`, not with `kubectl scale`, because each node is started with the list of all of them. That restarts the nodes one by one. When a cluster shrinks, the data of the removed nodes can no longer be queried, but stays on their volumes.
- **Disk space:** nothing is deleted by default, and volumes have 10 GiB. Set `persistence.size`, and a retention with `--set 'extraArgs={--retention=168h}'`.
- **Token:** after changing a Secret of your own, run `kubectl rollout restart statefulset/stratum-otel`. Nodes with different tokens refuse each other's requests until all have restarted, and keep the spans meant for each other.
- **TLS:** the chart does not set it up, so the token and all telemetry cross the cluster's network in clear text.
- **Uninstalling** leaves the volumes. Delete their claims to delete the data.

`charts/stratum-otel/values.yaml` describes all settings.

## Security

All listeners bind to `127.0.0.1` by default and need no setup there. Listening on any other address (for example `--http-addr=0.0.0.0:8080`) is refused unless a token is set or `--allow-unauthenticated` is given.

- **Token:** set `STRATUM_AUTH_TOKEN` or `--auth-token-file`. Every node of a cluster needs the same one. Clients send `Authorization: Bearer <token>` over gRPC and HTTP; browsers prompt for it (any user name, token as password). `loadgen` and `docker compose` read `STRATUM_AUTH_TOKEN` too. Only `/internal/v1/health` stays open.
- **TLS:** `--tls-cert` and `--tls-key` apply to all listeners. Give peers and `--self-url` as `https://` URLs, and `--tls-ca` if their certificates are not signed by a system-trusted CA. Without TLS the token crosses the network in clear text.
- **Host names:** without a token, the UI and API answer only to `localhost`, IP addresses, the name in `--self-url` and the name given to `--http-addr`. This keeps websites from reaching them through DNS rebinding. List any other name in `--allowed-hosts`; requests for unknown names get 403 and are logged. In a cluster without a token, each node's `--self-url` must use the name its peers call it by. `/internal/v1/health` answers to any name.
- **CORS:** other web origins cannot use the API unless listed in `--cors-origins`.

The config file keys are `auth_token`, `allow_unauthenticated`, `tls_cert_file`, `tls_key_file`, `tls_ca_file`, `cors_origins` and `allowed_hosts`.

## Configuration

`--config` names a JSON file; flags override it. Durations in it (`sampler.decision_wait`, `sampler.decision_tick`, `storage.flush_interval`, `storage.retention`) are strings such as `"3s"` or numbers of nanoseconds.

- **Sampling policies:** changes made in the UI or through `PUT /api/v1/sampler/policies` are saved in `sampling_policies.json` in the data directory. After a restart the settings changed that way override the config file and flags; delete the file to undo that. The nodes of a cluster share these changes: each goes to all healthy peers at once, and nodes compare their settings every 5 s, so one that was away catches up. Every setting has a version, and an older change never replaces a newer one. When two nodes change the same setting without knowing of each other, all nodes settle on the same one of the two. To undo shared changes, stop all nodes and delete the file on each; deleted on one node only, they come back from the others. Changes saved by a collector without this feature stay on their node until the setting is changed again. The exchange uses the cluster's token and TLS settings.
- **Retention:** nothing is deleted by default. `--retention=168h` (`storage.retention`) permanently deletes traces, metrics, logs and profiles that were written to disk longer ago than that; the timestamps inside the data do not matter. Because merged segments are deleted as a whole, data can stay up to a quarter of the retention longer, but no more than a day. Values under a minute are refused.
- **Compaction:** small segments of the same day are merged in the background into larger ones. `--compaction=false` (`storage.compaction`) turns that off.
- **Data directory:** only one collector can use a data directory at a time. A second one does not start.
- **Failed peers:** a peer is removed after `--peer-failure-threshold` (`peer_failure_threshold`, default 3) failed health probes in a row, and returns after one success. Probes run every 3 s. Until a dead peer is removed, spans meant for it stay on the node that received them.
- **Memory limit:** `--memory-limit-mib` (`memory_limit_mib`, default 512, at least 64) bounds the telemetry held in memory, by estimated size. Above it, OTLP requests are refused with the retryable errors `Unavailable` (gRPC) and 503 (HTTP), and spans forwarded by a peer stay on that peer. It is not a limit on the whole process: queries, the Go runtime and gRPC requests still being received come on top.
- **Request size:** OTLP requests may be up to 32 MiB, compressed and decompressed. Larger ones get `ResourceExhausted` or 413.

## Logs

Logs are accepted over OTLP gRPC and at `/v1/logs`. They are not sampled, and stay on the node that received them; queries ask all nodes. `GET /api/v1/logs` returns the newest records first and takes `service`, `trace_id`, `min_severity` (`TRACE` to `FATAL`, or a number), `q` (text in the body), `start_ns`, `end_ns` and `limit` (default 200, at most 10000). `GET /api/v1/export/logs.arrow` exports the logs of one node.

## Profiles & Flamegraphs

Standard `pprof` profiles (raw or gzip-compressed `profile.proto`, auto-detected by header or gzip magic bytes) and `text/plain` folded stacks (`frame1;frame2 123`) are accepted at `POST /v1/profiles` and `POST /ingest/pprof` on the OTLP HTTP listener (`:4318`), and at `POST /api/v1/profiles/pprof` on the Query API/UI listener (`:8080`). Optional query parameters: `service`, `profile_type`, `unit`, `trace_id`, and `span_id`. Payloads are bounded to 32 MiB compressed and decompressed, protected by the WAL and memory limiter, and stored in Parquet segments under `profiles/`.

- **Size when decoded:** a small profile can expand to a large one, because it names each function once and its rows repeat them. One that takes more than 192 MiB while it is decoded, by estimated size, is refused with 413. One that does not fit under the memory limit at the moment gets 503 and can be sent again. A profile larger than `--wal-max-mib` is accepted but cannot be logged (see [What a crash loses](#what-a-crash-loses)).
- **Long names:** function names over 1024 bytes and other texts in a `pprof` file over 4096 bytes lose their middle, marked with `…`.
- **Deep stacks:** 128 frames of a stack are stored. In a deeper one, a frame called `[truncated]` replaces the middle, so the root and the leaf, which the value belongs to, are kept. Flamegraphs do the same with stacks deeper than `max_depth` (default 64, from 2 to 128). A flamegraph with more than 65536 nodes also collects the rest in `[truncated]` frames.

Queries and export:

- `GET /api/v1/profiles/types` lists each pair of profile type and unit with its services and number of samples across the cluster. It takes the same filters as the flamegraph.
- `GET /api/v1/profiles/flamegraph` builds and merges an interactive flamegraph across healthy peers (`profile_type`, `unit`, `service`, `trace_id`, `q`, `start_ns`, `end_ns`, `max_depth`, `local_only`). It shows one pair of type and unit, since values in different units cannot be added up; units are not converted. Without `profile_type` or `unit` it takes the first matching pair that `/api/v1/profiles/types` lists: `cpu` before other types and `nanoseconds` before other units, then by name.
- `GET /api/v1/export/profiles.arrow` exports matching profile samples as an Arrow IPC stream.
- The **Profiles** tab in the UI provides interactive click-to-zoom flamegraphs, search highlighting with match percentage, top functions (`Self` vs `Total`), direct `.pprof` file upload, and trace-correlated drill-down from the **Traces** inspector.

## What a crash loses

Accepted data first goes to a write-ahead log in the `wal` folder of the data directory, and stays there until it is in a segment or was dropped by sampling. After a crash the next start reads it back, without duplicating what is in a segment already. Sampling decisions that were not written yet are made again.

- **Crash of the process:** nothing that was accepted is lost.
- **Power failure or crash of the machine:** up to 1 s of data. `--wal-sync` (`wal.sync`) changes that: `always` forces the log to disk before each request is answered and loses nothing, at the cost of slower requests; an interval such as `200ms` sets the time that can be lost; `none` leaves it to the operating system.
- **Size:** `--wal-max-mib` (`wal.max_mib`, default 512, at least 16) bounds the log. While it is full or cannot be written, data is still accepted but only held in memory, so a crash would lose it. This is logged and counted in `wal.rows_unlogged` of `/api/v1/storage/stats`.
- **Off:** with `--wal=false` (`wal.enabled`) a crash loses up to about 18 s of spans (3 s `decision_wait` plus 15 s `flush_interval`) and 15 s of metrics, logs and profiles.

Segments are synced to disk before they count as written. A normal shutdown writes everything and leaves the log empty. The metrics made by **Generate Demo** are not logged.

**Going back to a version without profiles:** stop the collector normally first, so that the log is empty. An older version skips profiles it finds in the log, with a message, and then deletes them. It leaves the segments in `profiles/` alone: they cannot be queried and do not expire until a version with profiles runs again.

## Testing

```sh
go test ./...
```

The chart is tested in a throwaway [kind](https://kind.sigs.k8s.io) cluster:

```bash
kind create cluster --name stratum-e2e
docker build -t stratum-otel:e2e .
bash scripts/chart-e2e.sh
kind delete cluster --name stratum-e2e
```

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
