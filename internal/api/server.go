package api

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stratum-otel/collector/internal/auth"
	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/demo"
	"github.com/stratum-otel/collector/internal/ingest"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/query"
	"github.com/stratum-otel/collector/internal/sampler"
	"github.com/stratum-otel/collector/internal/storage"
	"github.com/stratum-otel/collector/web"
)

// Server serves the Query API, internal peer API, Arrow/Parquet exports, and embedded UI.
type Server struct {
	nodeID     string
	store      *storage.Store
	sampler    *sampler.Engine
	clusterMgr *cluster.Manager
	router     *cluster.SpanRouter
	fedQuery   *query.FederatedEngine
	server     *http.Server
	listener   net.Listener

	token       string
	tlsConfig   *tls.Config
	corsOrigins []string
	crossOrigin *http.CrossOriginProtection

	allowedHosts    map[string]bool // lower case, without port
	hostLoggedAt    atomic.Int64    // Unix seconds
	memory          *ingest.MemoryLimiter
	policyMu        sync.Mutex // held while a policy change is saved and applied
	policies        sampler.SharedPolicies
	policySync      policySync
	savedPolicyPath string
	wal             *ingest.WAL // may be nil
}

const (
	maxPolicyBytes  = 1 << 20
	hostLogInterval = 10 // seconds
)

// NewServer constructs the HTTP API & UI Server.
func NewServer(
	nodeID string,
	store *storage.Store,
	samplerEng *sampler.Engine,
	clusterMgr *cluster.Manager,
	router *cluster.SpanRouter,
	fedQuery *query.FederatedEngine,
) *Server {
	s := &Server{
		nodeID:     nodeID,
		store:      store,
		sampler:    samplerEng,
		clusterMgr: clusterMgr,
		router:     router,
		fedQuery:   fedQuery,

		crossOrigin:  http.NewCrossOriginProtection(),
		allowedHosts: map[string]bool{"localhost": true},
		policySync:   newPolicySync(clusterMgr),
	}
	// Peers reach this node under its advertised name.
	if u, err := url.Parse(clusterMgr.Self().HTTPAddr); err == nil {
		s.AllowHosts(u.Host)
	}
	return s
}

// Secure requires token from clients when it is non-empty, serves TLS when tlsCfg is non-nil, and
// lets pages from corsOrigins call the API. Call it before Start.
func (s *Server) Secure(token string, tlsCfg *tls.Config, corsOrigins []string) error {
	s.token = token
	s.tlsConfig = tlsCfg
	for _, origin := range corsOrigins {
		if err := s.crossOrigin.AddTrustedOrigin(origin); err != nil {
			return fmt.Errorf("cors origin: %w", err)
		}
	}
	s.corsOrigins = corsOrigins
	return nil
}

// AllowHosts adds names under which the server may be reached when no token is set. localhost, IP
// addresses, the advertised URL's name and the listen address are always allowed. Call it before
// Start.
func (s *Server) AllowHosts(hosts ...string) {
	for _, h := range hosts {
		if h = hostName(h); h != "" {
			s.allowedHosts[h] = true
		}
	}
}

// LimitMemory makes the server refuse spans forwarded by peers while limiter is full. The peer then
// keeps them. Call it before Start.
func (s *Server) LimitMemory(limiter *ingest.MemoryLimiter) {
	s.memory = limiter
}

// SetWAL makes the server log the spans forwarded by peers and the profiles it receives. Call it before
// Start.
func (s *Server) SetWAL(wal *ingest.WAL) {
	s.wal = wal
}

// SavePoliciesTo keeps sampling-policy changes in the file at path, and reads those it has already.
// They must be in use by the sampler. Call it before Start.
func (s *Server) SavePoliciesTo(path string) error {
	s.savedPolicyPath = path
	saved, err := sampler.LoadSharedPolicies(path)
	if err != nil {
		return err
	}
	s.policies = saved
	return nil
}

// Handler builds the HTTP router with CORS and embedded static assets.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Public Query API
	mux.HandleFunc("/api/v1/traces", s.handleTraces)
	mux.HandleFunc("/api/v1/traces/", s.handleTraceDetail)
	mux.HandleFunc("/api/v1/services", s.handleServices)
	mux.HandleFunc("/api/v1/metrics/names", s.handleMetricNames)
	mux.HandleFunc("/api/v1/metrics/query", s.handleMetricQuery)
	mux.HandleFunc("/api/v1/logs", s.handleLogs)
	mux.HandleFunc("/api/v1/export/logs.arrow", s.handleExportLogsArrow)
	mux.HandleFunc("/api/v1/profiles/pprof", s.handleIngestPprof)
	mux.HandleFunc("/api/v1/profiles/types", s.handleProfileTypes)
	mux.HandleFunc("/api/v1/profiles/flamegraph", s.handleProfileFlamegraph)
	mux.HandleFunc("/api/v1/export/profiles.arrow", s.handleExportProfilesArrow)
	mux.HandleFunc("/api/v1/cluster/status", s.handleClusterStatus)
	mux.HandleFunc("/api/v1/sampler/stats", s.handleSamplerStats)
	mux.HandleFunc("/api/v1/sampler/policies", s.handleSamplerPolicies)
	mux.HandleFunc("/api/v1/storage/stats", s.handleStorageStats)
	mux.HandleFunc("/api/v1/storage/flush", s.handleStorageFlush)
	mux.HandleFunc("/api/v1/export/traces.arrow", s.handleExportTracesArrow)
	mux.HandleFunc("/api/v1/export/metrics.arrow", s.handleExportMetricsArrow)
	mux.HandleFunc("/api/v1/export/parquet", s.handleExportParquet)
	mux.HandleFunc("/api/v1/demo/generate", s.handleDemoGenerate)

	// Internal peer-to-peer endpoints
	mux.HandleFunc("/internal/v1/forward/traces", s.handleForwardTraces)

	mux.HandleFunc(policySyncPath, s.handlePolicySync)

	// Embedded Query UI
	staticFS, err := web.StaticFS()
	if err == nil {
		mux.Handle("/", http.FileServer(http.FS(staticFS)))
	}

	// Health stays open so that probes need no token.
	root := http.NewServeMux()
	root.HandleFunc("/internal/v1/health", s.handleHealth)
	root.Handle("/", s.checkHost(auth.RequireToken(s.token, mux)))
	return s.withCORS(s.crossOrigin.Handler(root))
}

// Start binds addr and begins serving HTTP requests asynchronously.
func (s *Server) Start(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen http api %s: %w", addr, err)
	}
	s.listener = ln
	s.AllowHosts(addr)
	s.server = &http.Server{Handler: s.Handler(), TLSConfig: s.tlsConfig}
	go func() {
		if s.tlsConfig != nil {
			_ = s.server.ServeTLS(ln, "", "")
			return
		}
		_ = s.server.Serve(ln)
	}()
	return nil
}

// Addr returns the bound listener address.
func (s *Server) Addr() string {
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// Stop gracefully shuts down the HTTP server.
func (s *Server) Stop(ctx context.Context) error {
	s.policySync.stop()
	if s.server == nil {
		return nil
	}
	return s.server.Shutdown(ctx)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"node_id": s.nodeID,
		"time":    time.Now().UTC().Format(time.RFC3339),
	})
}

func (s *Server) handleForwardTraces(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	defer r.Body.Close()
	reserved, err := s.memory.Reserve(min(max(r.ContentLength, 0), cluster.MaxForwardBytes))
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer reserved.Release()
	bodyRead := ingest.LimitBodyTime(w)
	var spans []model.Span
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, cluster.MaxForwardBytes)).Decode(&spans); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "forwarded batch is too large")
			return
		}
		writeError(w, http.StatusBadRequest, fmt.Sprintf("decode forwarded spans: %v", err))
		return
	}
	bodyRead()
	if err := reserved.Resize(model.ApproxBytes(spans)); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	if len(spans) > 0 {
		s.clusterMgr.RecordReceivedForwarded(uint64(len(spans)))
		s.wal.LogSpans(spans)
		// Deliver directly to local tail-sampler to guarantee no forwarding loops.
		s.sampler.Ingest(spans)
	}
	writeJSON(w, http.StatusOK, map[string]any{"accepted": len(spans)})
}

func (s *Server) handleTraces(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	attrKey, attrVal := parseAttrParam(q.Get("attr"))
	filter := query.TraceFilter{
		TraceID:       strings.TrimSpace(q.Get("trace_id")),
		Service:       strings.TrimSpace(q.Get("service")),
		SpanName:      strings.TrimSpace(q.Get("span_name")),
		Status:        strings.ToUpper(strings.TrimSpace(q.Get("status"))),
		MinDurationMs: parseFloat(q.Get("min_duration_ms")),
		MaxDurationMs: parseFloat(q.Get("max_duration_ms")),
		AttrKey:       attrKey,
		AttrValue:     attrVal,
		StartNs:       parseInt64(q.Get("start_ns")),
		EndNs:         parseInt64(q.Get("end_ns")),
		Limit:         int(parseInt64(q.Get("limit"))),
	}
	localOnly := strings.EqualFold(q.Get("local_only"), "true")
	res, err := s.fedQuery.QueryTraces(r.Context(), filter, q, localOnly)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleTraceDetail(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	traceID := strings.TrimPrefix(r.URL.Path, "/api/v1/traces/")
	traceID = strings.TrimSpace(traceID)
	if traceID == "" {
		writeError(w, http.StatusBadRequest, "missing trace_id")
		return
	}
	localOnly := strings.EqualFold(r.URL.Query().Get("local_only"), "true")
	detail, err := s.fedQuery.GetTrace(r.Context(), traceID, localOnly)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if detail == nil {
		writeError(w, http.StatusNotFound, "trace not found")
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleServices(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	localOnly := strings.EqualFold(q.Get("local_only"), "true")
	res, err := s.fedQuery.ServiceOverview(r.Context(), parseInt64(q.Get("start_ns")), parseInt64(q.Get("end_ns")), q, localOnly)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleMetricNames(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	localOnly := strings.EqualFold(r.URL.Query().Get("local_only"), "true")
	names, err := s.fedQuery.ListMetricNames(r.Context(), localOnly)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"metrics": names})
}

func (s *Server) handleMetricQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	mq := query.MetricQuery{
		Name:        strings.TrimSpace(q.Get("name")),
		Service:     strings.TrimSpace(q.Get("service")),
		StartNs:     parseInt64(q.Get("start_ns")),
		EndNs:       parseInt64(q.Get("end_ns")),
		StepSeconds: parseInt64(q.Get("step")),
		Aggregation: strings.TrimSpace(q.Get("agg")),
		GroupBy:     strings.TrimSpace(q.Get("group_by")),
		Partials:    strings.EqualFold(q.Get("partials"), "true"),
	}
	localOnly := strings.EqualFold(q.Get("local_only"), "true")
	res, err := s.fedQuery.QueryMetrics(r.Context(), mq, q, localOnly)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleClusterStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.clusterMgr.Status())
}

func (s *Server) handleSamplerStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.sampler.Stats())
}

func (s *Server) handleSamplerPolicies(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut && r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	defer r.Body.Close()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPolicyBytes))
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("read policies: %v", err))
		return
	}
	change, err := sampler.ParsePolicyChange(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("decode policies: %v", err))
		return
	}

	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	if status, err := s.applyPolicies(s.policies.Change(change, s.nodeID), change); err != nil {
		writeError(w, status, err.Error())
		return
	}
	s.policySync.request()
	writeJSON(w, http.StatusOK, s.sampler.Stats())
}

func (s *Server) handleStorageStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, struct {
		storage.StorageStats
		WAL *ingest.WALStats `json:"wal,omitempty"`
	}{s.store.Stats(), s.wal.Stats()})
}

func (s *Server) handleStorageFlush(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	// Evaluate all currently buffered traces first so they can be flushed to Parquet immediately.
	s.sampler.FlushAll()
	rows, err := s.store.Flush()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":               "flushed",
		"flushed_trace_rows":   rows.Spans,
		"flushed_metric_rows":  rows.Metrics,
		"flushed_log_rows":     rows.Logs,
		"flushed_profile_rows": rows.Profiles,
		"storage":              s.store.Stats(),
	})
}

func (s *Server) handleExportTracesArrow(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := storage.SpanFilter{
		TraceID: strings.TrimSpace(q.Get("trace_id")),
		Service: strings.TrimSpace(q.Get("service")),
		StartNs: parseInt64(q.Get("start_ns")),
		EndNs:   parseInt64(q.Get("end_ns")),
	}
	w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
	w.Header().Set("Content-Disposition", `attachment; filename="traces.arrow"`)
	if err := s.store.ExportTracesArrow(w, filter); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

func (s *Server) handleExportMetricsArrow(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := storage.MetricFilter{
		Name:    strings.TrimSpace(q.Get("name")),
		Service: strings.TrimSpace(q.Get("service")),
		StartNs: parseInt64(q.Get("start_ns")),
		EndNs:   parseInt64(q.Get("end_ns")),
	}
	w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
	w.Header().Set("Content-Disposition", `attachment; filename="metrics.arrow"`)
	if err := s.store.ExportMetricsArrow(w, filter); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

func (s *Server) handleExportParquet(w http.ResponseWriter, r *http.Request) {
	rel := r.URL.Query().Get("file")
	absPath, release, err := s.store.AcquireSegment(rel)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	defer release()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filepathBase(rel)))
	http.ServeFile(w, r, absPath)
}

func (s *Server) handleDemoGenerate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Traces   int  `json:"traces"`
		FlushNow bool `json:"flush_now"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
		_ = r.Body.Close()
	}
	if req.Traces <= 0 {
		req.Traces = 24
	}
	if req.Traces > 500 {
		req.Traces = 500
	}

	spansGen, metricsGen, profilesGen := demo.GenerateTraffic(
		r.Context(),
		func(spans []model.Span) {
			s.router.Route(r.Context(), spans)
		},
		func(points []model.MetricPoint) {
			s.store.AppendMetrics(points)
		},
		func(samples []model.ProfileSample) {
			s.wal.LogProfiles(samples)
			s.store.AppendProfiles(samples)
		},
		req.Traces,
		s.nodeID,
	)

	if req.FlushNow {
		s.sampler.FlushAll()
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"traces_requested":   req.Traces,
		"spans_generated":    spansGen,
		"metrics_generated":  metricsGen,
		"profiles_generated": profilesGen,
	})
}

// checkHost refuses requests for unknown host names when no token is set. Otherwise a website could
// point its own name at this server's address (DNS rebinding) and use the API as if it were the
// UI. That needs a name, so IP addresses are safe.
func (s *Server) checkHost(next http.Handler) http.Handler {
	if s.token != "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := hostName(r.Host)
		if s.allowedHosts[host] || net.ParseIP(host) != nil {
			next.ServeHTTP(w, r)
			return
		}
		now, last := time.Now().Unix(), s.hostLoggedAt.Load()
		if now-last >= hostLogInterval && s.hostLoggedAt.CompareAndSwap(last, now) {
			log.Printf("api: refused a request for unknown host %q; add it to --allowed-hosts if it is this server", r.Host)
		}
		writeError(w, http.StatusForbidden, "unknown host name: use localhost or an IP address, start the collector with --allowed-hosts, or set an auth token")
	})
}

// hostName returns the lower-case name or IP address of a host with or without a port.
func hostName(hostport string) string {
	host := strings.TrimSpace(hostport)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	return strings.ToLower(strings.TrimSuffix(host, "."))
}

// withCORS lets pages from the configured origins read responses. Others get no CORS headers.
func (s *Server) withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		origin := r.Header.Get("Origin")
		if origin == "" || !slices.Contains(s.corsOrigins, origin) {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	var body bytes.Buffer
	if err := json.NewEncoder(&body).Encode(v); err != nil {
		log.Printf("api: encoding a response failed: %v", err)
		status = http.StatusInternalServerError
		body.Reset()
		body.WriteString(`{"error":"the response could not be encoded"}` + "\n")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body.Bytes())
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func parseInt64(s string) int64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	v, _ := strconv.ParseInt(s, 10, 64)
	return v
}

func parseFloat(s string) float64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	v, _ := strconv.ParseFloat(s, 64)
	return v
}

func parseAttrParam(raw string) (string, string) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", ""
	}
	parts := strings.SplitN(raw, "=", 2)
	if len(parts) == 1 {
		return strings.TrimSpace(parts[0]), ""
	}
	return strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
}

func filepathBase(p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	if idx := strings.LastIndex(p, "/"); idx >= 0 {
		return p[idx+1:]
	}
	return p
}

// Keep config imported check clear if needed.
var _ config.SamplerConfig
