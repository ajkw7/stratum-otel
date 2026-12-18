package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/stratum-otel/collector/internal/api"
	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/ingest"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/query"
	"github.com/stratum-otel/collector/internal/sampler"
	"github.com/stratum-otel/collector/internal/storage"
)

func main() {
	cfg := config.DefaultConfig()

	configPath := flag.String("config", "", "optional path to JSON config file")
	nodeID := flag.String("node-id", cfg.NodeID, "unique collector node ID")
	selfURL := flag.String("self-url", cfg.SelfURL, "advertised HTTP base URL for peer routing")
	peersRaw := flag.String("peers", "", "comma-separated peers (id=http://host:port)")
	grpcAddr := flag.String("otlp-grpc", cfg.OTLPGRPCAddr, "OTLP gRPC listen address")
	otlpHTTPAddr := flag.String("otlp-http", cfg.OTLPHTTPAddr, "OTLP HTTP listen address")
	httpAddr := flag.String("http-addr", cfg.HTTPAddr, "Query API & UI listen address")
	dataDir := flag.String("data-dir", cfg.DataDir, "directory for columnar Parquet segments")
	decisionWait := flag.Duration("decision-wait", cfg.Sampler.DecisionWait, "tail-sampling decision wait")
	latencyMs := flag.Int64("latency-threshold-ms", cfg.Sampler.LatencyThresholdMs, "tail-sampling latency threshold in ms")
	probRate := flag.Float64("probabilistic-rate", cfg.Sampler.ProbabilisticRate, "tail-sampling probabilistic fallback rate (0..1)")
	flushInterval := flag.Duration("flush-interval", cfg.Storage.FlushInterval, "Parquet flush interval")
	compression := flag.String("compression", cfg.Storage.Compression, "Parquet compression: snappy, gzip, or none")
	flag.Parse()

	if *configPath != "" {
		if err := cfg.LoadFromFile(*configPath); err != nil {
			log.Fatalf("load config: %v", err)
		}
	}

	cfg.NodeID = *nodeID
	cfg.SelfURL = *selfURL
	cfg.OTLPGRPCAddr = *grpcAddr
	cfg.OTLPHTTPAddr = *otlpHTTPAddr
	cfg.HTTPAddr = *httpAddr
	cfg.DataDir = *dataDir
	cfg.Sampler.DecisionWait = *decisionWait
	cfg.Sampler.LatencyThresholdMs = *latencyMs
	cfg.Sampler.ProbabilisticRate = *probRate
	cfg.Storage.FlushInterval = *flushInterval
	cfg.Storage.Compression = *compression

	if *peersRaw != "" {
		peers, err := config.ParsePeers(*peersRaw)
		if err != nil {
			log.Fatalf("parse peers: %v", err)
		}
		cfg.Peers = peers
	}
	cfg.Normalize()

	// 1. Columnar Apache Arrow / Parquet storage
	store, err := storage.NewStore(cfg.DataDir, cfg.Storage)
	if err != nil {
		log.Fatalf("init storage: %v", err)
	}
	store.Start()

	// 2. Tail-based sampling engine
	samplerEng := sampler.NewEngine(cfg.Sampler, func(spans []model.Span) {
		store.AppendSpans(spans)
	})
	samplerEng.Start()

	// 3. Consistent-hash cluster membership & trace-ID router
	clusterMgr := cluster.NewManager(cfg.NodeID, cfg.SelfURL, cfg.Peers)
	clusterMgr.Start(3 * time.Second)
	router := cluster.NewSpanRouter(clusterMgr, samplerEng.Ingest)

	// 4. OTLP gRPC & HTTP ingestion servers
	onTraces := func(ctx context.Context, spans []model.Span) {
		router.Route(ctx, spans)
	}
	onMetrics := func(ctx context.Context, points []model.MetricPoint) {
		store.AppendMetrics(points)
	}

	grpcSrv := ingest.NewGRPCServer(cfg.NodeID, onTraces, onMetrics)
	if err := grpcSrv.Start(cfg.OTLPGRPCAddr); err != nil {
		log.Fatalf("start otlp grpc: %v", err)
	}

	otlpHTTPSrv := ingest.NewHTTPServer(cfg.NodeID, onTraces, onMetrics)
	if err := otlpHTTPSrv.Start(cfg.OTLPHTTPAddr); err != nil {
		log.Fatalf("start otlp http: %v", err)
	}

	// 5. Federated query engine & HTTP API + embedded UI
	localQuery := query.NewEngine(store, cfg.NodeID)
	fedQuery := query.NewFederatedEngine(localQuery, clusterMgr)
	apiSrv := api.NewServer(cfg.NodeID, store, samplerEng, clusterMgr, router, fedQuery)
	if err := apiSrv.Start(cfg.HTTPAddr); err != nil {
		log.Fatalf("start http api: %v", err)
	}

	log.Printf("stratum-otel node=%s listening | otlp-grpc=%s | otlp-http=%s | ui/api=%s | data=%s | peers=%d",
		cfg.NodeID, grpcSrv.Addr(), otlpHTTPSrv.Addr(), apiSrv.Addr(), cfg.DataDir, len(cfg.Peers))

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-sigCtx.Done()

	log.Printf("shutting down node=%s ...", cfg.NodeID)
	grpcSrv.Stop()
	otlpHTTPSrv.Stop()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = apiSrv.Stop(shutdownCtx)
	clusterMgr.Close()
	samplerEng.Close()
	if err := store.Close(); err != nil {
		log.Printf("storage close error: %v", err)
	}
	log.Printf("shutdown complete")
}
