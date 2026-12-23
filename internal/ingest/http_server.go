package ingest

import (
	"bytes"
	"compress/gzip"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/stratum-otel/collector/internal/auth"
	"github.com/stratum-otel/collector/internal/model"
)

const maxOTLPBodyBytes = 32 << 20 // 32 MiB, both as sent and decompressed

// HTTPServer accepts OTLP/HTTP trace, metric and log export requests (protobuf, JSON, optional gzip).
type HTTPServer struct {
	nodeID         string
	onTraces       TraceConsumer
	onMetrics      MetricConsumer
	onLogs         LogConsumer // nil refuses logs
	server         *http.Server
	listener       net.Listener
	token          string
	tlsConfig      *tls.Config
	memory         *MemoryLimiter
	ingestedSpans  atomic.Uint64
	ingestedPoints atomic.Uint64
}

// NewHTTPServer creates an OTLP/HTTP server.
func NewHTTPServer(nodeID string, onTraces TraceConsumer, onMetrics MetricConsumer) *HTTPServer {
	return &HTTPServer{
		nodeID:    nodeID,
		onTraces:  onTraces,
		onMetrics: onMetrics,
	}
}

// Secure requires token from clients when it is non-empty and serves TLS when tlsCfg is non-nil.
// Call it before Start.
func (h *HTTPServer) Secure(token string, tlsCfg *tls.Config) {
	h.token = token
	h.tlsConfig = tlsCfg
}

// LimitMemory makes the server refuse data with the retryable status 503 while limiter is full.
// Call it before Start.
func (h *HTTPServer) LimitMemory(limiter *MemoryLimiter) {
	h.memory = limiter
}

// AcceptLogs makes the server offer POST /v1/logs. Call it before Start.
func (h *HTTPServer) AcceptLogs(onLogs LogConsumer) {
	h.onLogs = onLogs
}

// Handler returns the HTTP handler exposing POST /v1/traces, /v1/metrics and /v1/logs.
func (h *HTTPServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/traces", h.handleTraces)
	mux.HandleFunc("/v1/metrics", h.handleMetrics)
	if h.onLogs != nil {
		mux.HandleFunc("/v1/logs", h.handleLogs)
	}
	return auth.RequireToken(h.token, mux)
}

// Start binds addr and begins serving OTLP/HTTP traffic asynchronously.
func (h *HTTPServer) Start(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen otlp http %s: %w", addr, err)
	}
	h.listener = ln
	h.server = &http.Server{Handler: h.Handler(), TLSConfig: h.tlsConfig}
	go func() {
		if h.tlsConfig != nil {
			_ = h.server.ServeTLS(ln, "", "")
			return
		}
		_ = h.server.Serve(ln)
	}()
	return nil
}

// Addr returns the bound listener address, or empty if not started.
func (h *HTTPServer) Addr() string {
	if h.listener == nil {
		return ""
	}
	return h.listener.Addr().String()
}

// Stop shuts down the OTLP/HTTP server.
func (h *HTTPServer) Stop() {
	if h.server != nil {
		_ = h.server.Close()
	}
}

// Counters returns total spans and metric points ingested over OTLP/HTTP.
func (h *HTTPServer) Counters() (spans uint64, points uint64) {
	return h.ingestedSpans.Load(), h.ingestedPoints.Load()
}

func (h *HTTPServer) handleTraces(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	reserved, err := h.memory.Reserve(min(max(r.ContentLength, 0), maxOTLPBodyBytes))
	if err != nil {
		writeMemoryFull(w, err)
		return
	}
	defer reserved.Release()
	body, err := readMaybeGzip(w, r)
	if err != nil {
		writeBodyError(w, err)
		return
	}
	if err := reserved.Resize(int64(len(body))); err != nil {
		writeMemoryFull(w, err)
		return
	}

	req := &collectortracepb.ExportTraceServiceRequest{}
	isJSON := isJSONContentType(r.Header.Get("Content-Type"))
	if err := unmarshalOTLP(body, isJSON, req); err != nil {
		http.Error(w, fmt.Sprintf("decode otlp traces: %v", err), http.StatusBadRequest)
		return
	}

	spans := model.ConvertOTLPTraces(req, h.nodeID)
	if err := reserved.Resize(model.ApproxBytes(spans)); err != nil {
		writeMemoryFull(w, err)
		return
	}
	if len(spans) > 0 {
		h.ingestedSpans.Add(uint64(len(spans)))
		if h.onTraces != nil {
			h.onTraces(r.Context(), spans)
		}
	}

	writeOTLPResponse(w, isJSON, &collectortracepb.ExportTraceServiceResponse{})
}

func (h *HTTPServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	reserved, err := h.memory.Reserve(min(max(r.ContentLength, 0), maxOTLPBodyBytes))
	if err != nil {
		writeMemoryFull(w, err)
		return
	}
	defer reserved.Release()
	body, err := readMaybeGzip(w, r)
	if err != nil {
		writeBodyError(w, err)
		return
	}
	if err := reserved.Resize(int64(len(body))); err != nil {
		writeMemoryFull(w, err)
		return
	}

	req := &collectormetricspb.ExportMetricsServiceRequest{}
	isJSON := isJSONContentType(r.Header.Get("Content-Type"))
	if err := unmarshalOTLP(body, isJSON, req); err != nil {
		http.Error(w, fmt.Sprintf("decode otlp metrics: %v", err), http.StatusBadRequest)
		return
	}

	pts := model.ConvertOTLPMetrics(req, h.nodeID)
	if err := reserved.Resize(model.ApproxBytes(pts)); err != nil {
		writeMemoryFull(w, err)
		return
	}
	if len(pts) > 0 {
		h.ingestedPoints.Add(uint64(len(pts)))
		if h.onMetrics != nil {
			h.onMetrics(r.Context(), pts)
		}
	}

	writeOTLPResponse(w, isJSON, &collectormetricspb.ExportMetricsServiceResponse{})
}

func (h *HTTPServer) handleLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	reserved, err := h.memory.Reserve(min(max(r.ContentLength, 0), maxOTLPBodyBytes))
	if err != nil {
		writeMemoryFull(w, err)
		return
	}
	defer reserved.Release()
	body, err := readMaybeGzip(w, r)
	if err != nil {
		writeBodyError(w, err)
		return
	}
	if err := reserved.Resize(int64(len(body))); err != nil {
		writeMemoryFull(w, err)
		return
	}

	req := &collectorlogspb.ExportLogsServiceRequest{}
	isJSON := isJSONContentType(r.Header.Get("Content-Type"))
	if err := unmarshalOTLP(body, isJSON, req); err != nil {
		http.Error(w, fmt.Sprintf("decode otlp logs: %v", err), http.StatusBadRequest)
		return
	}

	records := model.ConvertOTLPLogs(req, h.nodeID, time.Now())
	if err := reserved.Resize(model.ApproxBytes(records)); err != nil {
		writeMemoryFull(w, err)
		return
	}
	if len(records) > 0 {
		h.onLogs(r.Context(), records)
	}

	writeOTLPResponse(w, isJSON, &collectorlogspb.ExportLogsServiceResponse{})
}

// readMaybeGzip returns the decompressed body, or an *http.MaxBytesError if it is over
// maxOTLPBodyBytes before or after decompression.
func readMaybeGzip(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	reader := http.MaxBytesReader(w, r.Body, maxOTLPBodyBytes)
	defer r.Body.Close()

	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gz, err := gzip.NewReader(reader)
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		reader = http.MaxBytesReader(w, gz, maxOTLPBodyBytes)
	}
	return io.ReadAll(reader)
}

func writeBodyError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		http.Error(w, fmt.Sprintf("body is larger than %d MiB", tooLarge.Limit>>20), http.StatusRequestEntityTooLarge)
		return
	}
	http.Error(w, fmt.Sprintf("read body: %v", err), http.StatusBadRequest)
}

func writeMemoryFull(w http.ResponseWriter, err error) {
	w.Header().Set("Retry-After", "1")
	http.Error(w, err.Error(), http.StatusServiceUnavailable)
}

func isJSONContentType(ct string) bool {
	return strings.Contains(strings.ToLower(ct), "application/json")
}

func unmarshalOTLP(body []byte, isJSON bool, msg proto.Message) error {
	if isJSON {
		body = normalizeOTLPJSONIDs(body)
		opts := protojson.UnmarshalOptions{DiscardUnknown: true}
		return opts.Unmarshal(body, msg)
	}
	return proto.Unmarshal(body, msg)
}

// normalizeOTLPJSONIDs rewrites trace and span IDs, which OTLP/JSON writes in hex, to the base64
// that protojson expects for bytes fields. A body it cannot read is returned as it is.
func normalizeOTLPJSONIDs(body []byte) []byte {
	if !json.Valid(body) {
		return body
	}
	// Numbers are kept as written: nanosecond timestamps do not fit a float64 exactly.
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return body
	}
	convertHexIDs(v)
	out, err := json.Marshal(v)
	if err != nil {
		return body
	}
	return out
}

func convertHexIDs(v any) {
	switch val := v.(type) {
	case map[string]any:
		for k, item := range val {
			switch k {
			case "traceId", "trace_id":
				if s, ok := item.(string); ok && len(s) == 32 {
					if raw, err := hex.DecodeString(s); err == nil {
						val[k] = base64.StdEncoding.EncodeToString(raw)
						continue
					}
				}
			case "spanId", "span_id", "parentSpanId", "parent_span_id":
				if s, ok := item.(string); ok && len(s) == 16 {
					if raw, err := hex.DecodeString(s); err == nil {
						val[k] = base64.StdEncoding.EncodeToString(raw)
						continue
					}
				}
			}
			convertHexIDs(item)
		}
	case []any:
		for _, item := range val {
			convertHexIDs(item)
		}
	}
}

func writeOTLPResponse(w http.ResponseWriter, isJSON bool, msg proto.Message) {
	if isJSON {
		data, err := protojson.Marshal(msg)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return
	}
	data, err := proto.Marshal(msg)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}
