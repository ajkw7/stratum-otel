package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/demo"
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
}

// NewServer constructs the HTTP API & UI Server.
func NewServer(
	nodeID string,
	store *storage.Store,
	samplerEng *sampler.Engine,
	clusterMgr *cluster.Manager,
	router *cluster.SpanRouter,
	fedQuery *query.FederatedEngine,
) *Server {
	return &Server{
		nodeID:     nodeID,
		store:      store,
		sampler:    samplerEng,
		clusterMgr: clusterMgr,
		router:     router,
		fedQuery:   fedQuery,
	}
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
	mux.HandleFunc("/internal/v1/health", s.handleHealth)
	mux.HandleFunc("/internal/v1/forward/traces", s.handleForwardTraces)

	// Embedded Query UI
	staticFS, err := web.StaticFS()
	if err == nil {
		mux.Handle("/", http.FileServer(http.FS(staticFS)))
	}

	return withCORS(mux)
}

// Start binds addr and begins serving HTTP requests asynchronously.
func (s *Server) Start(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen http api %s: %w", addr, err)
	}
	s.listener = ln
	s.server = &http.Server{Handler: s.Handler()}
	go func() {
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
	var spans []model.Span
	if err := json.NewDecoder(r.Body).Decode(&spans); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("decode forwarded spans: %v", err))
		return
	}
	if len(spans) > 0 {
		s.clusterMgr.RecordReceivedForwarded(uint64(len(spans)))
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
	cur := s.sampler.Stats().Config
	if err := json.NewDecoder(r.Body).Decode(&cur); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("decode policies: %v", err))
		return
	}
	s.sampler.UpdatePolicies(cur)
	writeJSON(w, http.StatusOK, s.sampler.Stats())
}

func (s *Server) handleStorageStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.store.Stats())
}

func (s *Server) handleStorageFlush(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	// Evaluate all currently buffered traces first so they can be flushed to Parquet immediately.
	s.sampler.FlushAll()
	trRows, mRows, err := s.store.FlushNow()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":              "flushed",
		"flushed_trace_rows":  trRows,
		"flushed_metric_rows": mRows,
		"storage":             s.store.Stats(),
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
	absPath, err := s.store.SegmentPath(rel)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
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

	spansGen, metricsGen := demo.GenerateTraffic(
		r.Context(),
		func(spans []model.Span) {
			s.router.Route(r.Context(), spans)
		},
		func(points []model.MetricPoint) {
			s.store.AppendMetrics(points)
		},
		req.Traces,
		s.nodeID,
	)

	if req.FlushNow {
		s.sampler.FlushAll()
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"traces_requested":  req.Traces,
		"spans_generated":   spansGen,
		"metrics_generated": metricsGen,
	})
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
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
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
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
