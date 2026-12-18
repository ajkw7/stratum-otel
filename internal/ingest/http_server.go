package ingest

import (
	"compress/gzip"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"

	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/stratum-otel/collector/internal/model"
)

const maxOTLPBodyBytes = 32 << 20 // 32 MiB

// HTTPServer accepts OTLP/HTTP trace and metric export requests (protobuf, JSON, optional gzip).
type HTTPServer struct {
	nodeID         string
	onTraces       TraceConsumer
	onMetrics      MetricConsumer
	server         *http.Server
	listener       net.Listener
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

// Handler returns the HTTP handler exposing POST /v1/traces and POST /v1/metrics.
func (h *HTTPServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/traces", h.handleTraces)
	mux.HandleFunc("/v1/metrics", h.handleMetrics)
	return mux
}

// Start binds addr and begins serving OTLP/HTTP traffic asynchronously.
func (h *HTTPServer) Start(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen otlp http %s: %w", addr, err)
	}
	h.listener = ln
	h.server = &http.Server{Handler: h.Handler()}
	go func() {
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
	body, err := readMaybeGzip(r)
	if err != nil {
		http.Error(w, fmt.Sprintf("read body: %v", err), http.StatusBadRequest)
		return
	}

	req := &collectortracepb.ExportTraceServiceRequest{}
	isJSON := isJSONContentType(r.Header.Get("Content-Type"))
	if err := unmarshalOTLP(body, isJSON, req); err != nil {
		http.Error(w, fmt.Sprintf("decode otlp traces: %v", err), http.StatusBadRequest)
		return
	}

	spans := model.ConvertOTLPTraces(req, h.nodeID)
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
	body, err := readMaybeGzip(r)
	if err != nil {
		http.Error(w, fmt.Sprintf("read body: %v", err), http.StatusBadRequest)
		return
	}

	req := &collectormetricspb.ExportMetricsServiceRequest{}
	isJSON := isJSONContentType(r.Header.Get("Content-Type"))
	if err := unmarshalOTLP(body, isJSON, req); err != nil {
		http.Error(w, fmt.Sprintf("decode otlp metrics: %v", err), http.StatusBadRequest)
		return
	}

	pts := model.ConvertOTLPMetrics(req, h.nodeID)
	if len(pts) > 0 {
		h.ingestedPoints.Add(uint64(len(pts)))
		if h.onMetrics != nil {
			h.onMetrics(r.Context(), pts)
		}
	}

	writeOTLPResponse(w, isJSON, &collectormetricspb.ExportMetricsServiceResponse{})
}

func readMaybeGzip(r *http.Request) ([]byte, error) {
	var reader io.Reader = io.LimitReader(r.Body, maxOTLPBodyBytes)
	defer r.Body.Close()

	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gz, err := gzip.NewReader(reader)
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		reader = io.LimitReader(gz, maxOTLPBodyBytes)
	}
	return io.ReadAll(reader)
}

func isJSONContentType(ct string) bool {
	return strings.Contains(strings.ToLower(ct), "application/json")
}

func unmarshalOTLP(body []byte, isJSON bool, msg proto.Message) error {
	if isJSON {
		opts := protojson.UnmarshalOptions{DiscardUnknown: true}
		return opts.Unmarshal(body, msg)
	}
	return proto.Unmarshal(body, msg)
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
