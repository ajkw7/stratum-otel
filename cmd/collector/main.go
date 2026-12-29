package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/stratum-otel/collector/internal/api"
	"github.com/stratum-otel/collector/internal/auth"
	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/ingest"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/query"
	"github.com/stratum-otel/collector/internal/sampler"
	"github.com/stratum-otel/collector/internal/storage"
)

// policySyncInterval is how often sampling policies are compared with the peers', besides right after
// a change.
const policySyncInterval = 5 * time.Second

// loadConfig merges the defaults, the optional JSON config file and the flags given in args, in
// increasing precedence.
func loadConfig(fs *flag.FlagSet, args []string) (config.Config, error) {
	cfg := config.DefaultConfig()

	configPath := fs.String("config", "", "optional path to JSON config file")
	nodeID := fs.String("node-id", cfg.NodeID, "unique collector node ID")
	selfURL := fs.String("self-url", cfg.SelfURL, "advertised HTTP base URL for peer routing")
	peersRaw := fs.String("peers", "", "comma-separated peers (id=http://host:port)")
	grpcAddr := fs.String("otlp-grpc", cfg.OTLPGRPCAddr, "OTLP gRPC listen address")
	otlpHTTPAddr := fs.String("otlp-http", cfg.OTLPHTTPAddr, "OTLP HTTP listen address")
	httpAddr := fs.String("http-addr", cfg.HTTPAddr, "Query API & UI listen address")
	dataDir := fs.String("data-dir", cfg.DataDir, "directory for columnar Parquet segments")
	decisionWait := fs.Duration("decision-wait", cfg.Sampler.DecisionWait, "tail-sampling decision wait")
	latencyMs := fs.Int64("latency-threshold-ms", cfg.Sampler.LatencyThresholdMs, "tail-sampling latency threshold in ms")
	probRate := fs.Float64("probabilistic-rate", cfg.Sampler.ProbabilisticRate, "tail-sampling probabilistic fallback rate (0..1)")
	flushInterval := fs.Duration("flush-interval", cfg.Storage.FlushInterval, "Parquet flush interval")
	compression := fs.String("compression", cfg.Storage.Compression, "Parquet compression: snappy, gzip, or none")
	retention := fs.Duration("retention", cfg.Storage.Retention, "delete segments this long after they were written, e.g. 168h (default 0: keep everything)")
	compaction := fs.Bool("compaction", cfg.Storage.Compaction, "merge small Parquet segments into larger ones")
	wal := fs.Bool("wal", cfg.WAL.Enabled, "log accepted data to disk at once, so that a crash does not lose it")
	walSync := fs.String("wal-sync", cfg.WAL.Sync, "when the log is forced to disk: always, none, or an interval")
	walMax := fs.Int("wal-max-mib", cfg.WAL.MaxMiB, "largest size of the log in MiB; data beyond it is accepted without protection")
	tokenFile := fs.String("auth-token-file", "", "file holding the token required from clients and sent to peers (or set STRATUM_AUTH_TOKEN)")
	allowUnauthenticated := fs.Bool("allow-unauthenticated", false, "allow listening beyond loopback without an auth token")
	tlsCert := fs.String("tls-cert", "", "TLS certificate file for all listeners")
	tlsKey := fs.String("tls-key", "", "TLS key file for all listeners")
	tlsCA := fs.String("tls-ca", "", "CA file for verifying peers (default: system roots)")
	allowedHosts := fs.String("allowed-hosts", "", "comma-separated host names the query API may be reached under without a token, besides localhost, IP addresses and the name in --self-url")
	peerFailures := fs.Int("peer-failure-threshold", cfg.PeerFailureThreshold, "failed health probes in a row before a peer is removed")
	memoryLimit := fs.Int("memory-limit-mib", cfg.MemoryLimitMiB, "telemetry held in memory before new data is refused, in MiB")
	corsOrigins := fs.String("cors-origins", "", "comma-separated web origins allowed to call the query API")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}

	if *configPath != "" {
		if err := cfg.LoadFromFile(*configPath); err != nil {
			return cfg, fmt.Errorf("load config: %w", err)
		}
	}

	if token := strings.TrimSpace(os.Getenv("STRATUM_AUTH_TOKEN")); token != "" {
		cfg.AuthToken = token
	}

	// Only flags given on the command line override the file; the rest hold defaults.
	var err error
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "node-id":
			cfg.NodeID = *nodeID
		case "self-url":
			cfg.SelfURL = *selfURL
		case "peers":
			var perr error
			if cfg.Peers, perr = config.ParsePeers(*peersRaw); perr != nil {
				err = fmt.Errorf("parse peers: %w", perr)
			}
		case "otlp-grpc":
			cfg.OTLPGRPCAddr = *grpcAddr
		case "otlp-http":
			cfg.OTLPHTTPAddr = *otlpHTTPAddr
		case "http-addr":
			cfg.HTTPAddr = *httpAddr
		case "data-dir":
			cfg.DataDir = *dataDir
		case "decision-wait":
			cfg.Sampler.DecisionWait = *decisionWait
		case "latency-threshold-ms":
			cfg.Sampler.LatencyThresholdMs = *latencyMs
		case "probabilistic-rate":
			cfg.Sampler.ProbabilisticRate = *probRate
		case "flush-interval":
			cfg.Storage.FlushInterval = *flushInterval
		case "compression":
			cfg.Storage.Compression = *compression
		case "retention":
			cfg.Storage.Retention = *retention
		case "compaction":
			cfg.Storage.Compaction = *compaction
		case "wal":
			cfg.WAL.Enabled = *wal
		case "wal-sync":
			cfg.WAL.Sync = *walSync
		case "wal-max-mib":
			cfg.WAL.MaxMiB = *walMax
		case "auth-token-file":
			data, rerr := os.ReadFile(*tokenFile)
			if cfg.AuthToken = strings.TrimSpace(string(data)); rerr != nil {
				err = fmt.Errorf("read auth token: %w", rerr)
			} else if cfg.AuthToken == "" {
				err = fmt.Errorf("auth token file %s is empty", *tokenFile)
			}
		case "allow-unauthenticated":
			cfg.AllowUnauthenticated = *allowUnauthenticated
		case "tls-cert":
			cfg.TLSCertFile = *tlsCert
		case "tls-key":
			cfg.TLSKeyFile = *tlsKey
		case "tls-ca":
			cfg.TLSCAFile = *tlsCA
		case "cors-origins":
			cfg.CORSOrigins = splitList(*corsOrigins)
		case "allowed-hosts":
			cfg.AllowedHosts = splitList(*allowedHosts)
		case "peer-failure-threshold":
			cfg.PeerFailureThreshold = *peerFailures
		case "memory-limit-mib":
			cfg.MemoryLimitMiB = *memoryLimit
		}
	})
	if err != nil {
		return cfg, err
	}
	cfg.Normalize()
	if err := cfg.CheckRetention(); err != nil {
		return cfg, err
	}
	if _, err := cfg.WAL.SyncInterval(); err != nil {
		return cfg, err
	}
	return cfg, cfg.CheckExposure()
}

// splitList returns the non-empty items of a comma-separated list.
func splitList(raw string) []string {
	var out []string
	for _, item := range strings.Split(raw, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// applySavedPolicies makes the changes saved at path to cfg.
func applySavedPolicies(cfg *config.Config, path string) error {
	saved, err := sampler.LoadSavedPolicies(path)
	if err != nil {
		return err
	}
	if len(saved) == 0 {
		return nil
	}
	if cfg.Sampler, err = saved.Apply(cfg.Sampler); err != nil {
		return fmt.Errorf("apply saved sampling policies in %s: %w", path, err)
	}
	cfg.Normalize()
	log.Printf("sampling policies saved in %s override the configuration; delete the file to undo", path)
	return nil
}

func main() {
	cfg, err := loadConfig(flag.CommandLine, os.Args[1:])
	if err != nil {
		log.Fatal(err)
	}

	serverTLS, err := auth.ServerTLS(cfg.TLSCertFile, cfg.TLSKeyFile)
	if err != nil {
		log.Fatal(err)
	}
	peerTLS, err := auth.ClientTLS(cfg.TLSCAFile)
	if err != nil {
		log.Fatal(err)
	}
	for _, addr := range []string{cfg.OTLPGRPCAddr, cfg.OTLPHTTPAddr, cfg.HTTPAddr} {
		if config.IsLoopback(addr) {
			continue
		}
		if cfg.AuthToken == "" {
			log.Printf("WARNING: %s accepts unauthenticated clients", addr)
		} else if serverTLS == nil {
			log.Printf("WARNING: %s receives the auth token without TLS", addr)
		}
	}

	// 1. Columnar Apache Arrow / Parquet storage
	store, err := storage.NewStore(cfg.DataDir, cfg.Storage)
	if err != nil {
		log.Fatalf("init storage: %v", err)
	}

	// 2. Tail-based sampling engine
	savedPolicies := filepath.Join(cfg.DataDir, "sampling_policies.json")
	if err := applySavedPolicies(&cfg, savedPolicies); err != nil {
		log.Fatal(err)
	}
	samplerEng := sampler.NewEngine(cfg.Sampler, func(spans []model.Span) {
		store.AppendSpans(spans)
	})

	// 3. Write-ahead log, and what the last process left in it
	syncInterval, err := cfg.WAL.SyncInterval()
	if err != nil {
		log.Fatal(err)
	}
	memoryLimit := int64(cfg.MemoryLimitMiB) << 20
	wal, err := ingest.OpenWAL(filepath.Join(cfg.DataDir, "wal"), ingest.WALOptions{
		MaxBytes:     int64(cfg.WAL.MaxMiB) << 20,
		SyncInterval: syncInterval,
		ReplayOnly:   !cfg.WAL.Enabled,
		Flush:        func() { _, _, _ = store.FlushNow() },
	})
	if err != nil {
		log.Fatal(err)
	}
	store.SetWAL(wal)
	samplerEng.OnDrop(func(spans []model.Span) { storage.Settle(wal, spans) })
	if err := ingest.Recover(wal, store, samplerEng, memoryLimit/2); err != nil {
		log.Fatalf("recover: %v", err)
	}
	store.Start()
	samplerEng.Start()

	// 4. Consistent-hash cluster membership & trace-ID router
	clusterMgr := cluster.NewManager(cfg.NodeID, cfg.SelfURL, cfg.Peers)
	clusterMgr.SecurePeers(cfg.AuthToken, peerTLS)
	clusterMgr.SetFailureThreshold(cfg.PeerFailureThreshold)
	clusterMgr.Start(3 * time.Second)
	router := cluster.NewSpanRouter(clusterMgr, func(spans []model.Span) {
		wal.LogSpans(spans)
		samplerEng.Ingest(spans)
	})

	// 5. OTLP gRPC & HTTP ingestion servers
	onTraces := func(ctx context.Context, spans []model.Span) {
		router.Route(ctx, spans)
	}
	onMetrics := func(ctx context.Context, points []model.MetricPoint) {
		wal.LogMetrics(points)
		store.AppendMetrics(points)
	}

	onLogs := func(ctx context.Context, records []model.LogRecord) {
		wal.LogRecords(records)
		store.AppendLogs(records)
	}

	onProfiles := func(ctx context.Context, samples []model.ProfileSample) {
		wal.LogProfiles(samples)
		store.AppendProfiles(samples)
	}

	memory := ingest.NewMemoryLimiter(memoryLimit, func() int64 {
		return samplerEng.BufferedBytes() + store.BufferedBytes()
	})

	grpcSrv := ingest.NewGRPCServer(cfg.NodeID, onTraces, onMetrics)
	grpcSrv.Secure(cfg.AuthToken, serverTLS)
	grpcSrv.LimitMemory(memory)
	grpcSrv.AcceptLogs(onLogs)
	if err := grpcSrv.Start(cfg.OTLPGRPCAddr); err != nil {
		log.Fatalf("start otlp grpc: %v", err)
	}

	otlpHTTPSrv := ingest.NewHTTPServer(cfg.NodeID, onTraces, onMetrics)
	otlpHTTPSrv.Secure(cfg.AuthToken, serverTLS)
	otlpHTTPSrv.LimitMemory(memory)
	otlpHTTPSrv.AcceptLogs(onLogs)
	otlpHTTPSrv.AcceptProfiles(onProfiles)
	if err := otlpHTTPSrv.Start(cfg.OTLPHTTPAddr); err != nil {
		log.Fatalf("start otlp http: %v", err)
	}

	// 6. Federated query engine & HTTP API + embedded UI
	localQuery := query.NewEngine(store, cfg.NodeID)
	fedQuery := query.NewFederatedEngine(localQuery, clusterMgr)
	apiSrv := api.NewServer(cfg.NodeID, store, samplerEng, clusterMgr, router, fedQuery)
	if err := apiSrv.Secure(cfg.AuthToken, serverTLS, cfg.CORSOrigins); err != nil {
		log.Fatal(err)
	}
	apiSrv.AllowHosts(cfg.AllowedHosts...)
	apiSrv.LimitMemory(memory)
	apiSrv.SetWAL(wal)
	if err := apiSrv.SavePoliciesTo(savedPolicies); err != nil {
		log.Fatal(err)
	}
	if err := apiSrv.Start(cfg.HTTPAddr); err != nil {
		log.Fatalf("start http api: %v", err)
	}
	apiSrv.StartPolicySync(policySyncInterval)

	log.Printf("stratum-otel node=%s listening | otlp-grpc=%s | otlp-http=%s | ui/api=%s | data=%s | peers=%d",
		cfg.NodeID, grpcSrv.Addr(), otlpHTTPSrv.Addr(), apiSrv.Addr(), cfg.DataDir, len(cfg.Peers))

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-sigCtx.Done()
	stop() // a second signal ends the process at once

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
	wal.Close()
	log.Printf("shutdown complete")
}
