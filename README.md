# Stratum OTel

Go OpenTelemetry collector with OTLP gRPC (`:4317`) and HTTP (`:4318`) ingestion, consistent-hash peer forwarding, tail-based sampling, Arrow/Parquet storage, and an embedded query UI (`:8080`).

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
