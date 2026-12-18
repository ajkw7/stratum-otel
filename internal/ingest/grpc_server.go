package ingest

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"

	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"

	"github.com/stratum-otel/collector/internal/model"
)

// TraceConsumer handles ingested canonical spans.
type TraceConsumer func(ctx context.Context, spans []model.Span)

// MetricConsumer handles ingested canonical metric points.
type MetricConsumer func(ctx context.Context, points []model.MetricPoint)

// GRPCServer accepts OTLP gRPC trace and metric export requests.
type GRPCServer struct {
	collectortracepb.UnimplementedTraceServiceServer

	nodeID         string
	onTraces       TraceConsumer
	onMetrics      MetricConsumer
	server         *grpc.Server
	listener       net.Listener
	ingestedSpans  atomic.Uint64
	ingestedPoints atomic.Uint64
}

// NewGRPCServer creates an OTLP gRPC server.
func NewGRPCServer(nodeID string, onTraces TraceConsumer, onMetrics MetricConsumer) *GRPCServer {
	gs := &GRPCServer{
		nodeID:    nodeID,
		onTraces:  onTraces,
		onMetrics: onMetrics,
		server:    grpc.NewServer(),
	}
	collectortracepb.RegisterTraceServiceServer(gs.server, gs)
	collectormetricspb.RegisterMetricsServiceServer(gs.server, &metricsServiceAdapter{parent: gs})
	return gs
}

// Export implements OTLP TraceService.Export.
func (g *GRPCServer) Export(ctx context.Context, req *collectortracepb.ExportTraceServiceRequest) (*collectortracepb.ExportTraceServiceResponse, error) {
	spans := model.ConvertOTLPTraces(req, g.nodeID)
	if len(spans) > 0 {
		g.ingestedSpans.Add(uint64(len(spans)))
		if g.onTraces != nil {
			g.onTraces(ctx, spans)
		}
	}
	return &collectortracepb.ExportTraceServiceResponse{}, nil
}

// metricsServiceAdapter dispatches metrics Export calls without method name collision with TraceService.Export.
type metricsServiceAdapter struct {
	collectormetricspb.UnimplementedMetricsServiceServer
	parent *GRPCServer
}

func (m *metricsServiceAdapter) Export(ctx context.Context, req *collectormetricspb.ExportMetricsServiceRequest) (*collectormetricspb.ExportMetricsServiceResponse, error) {
	pts := model.ConvertOTLPMetrics(req, m.parent.nodeID)
	if len(pts) > 0 {
		m.parent.ingestedPoints.Add(uint64(len(pts)))
		if m.parent.onMetrics != nil {
			m.parent.onMetrics(ctx, pts)
		}
	}
	return &collectormetricspb.ExportMetricsServiceResponse{}, nil
}

// Start binds addr and starts serving OTLP gRPC traffic asynchronously.
func (g *GRPCServer) Start(addr string) error {
	// Rebuild server so MetricsService uses the distinct adapter method.
	g.server = grpc.NewServer()
	collectortracepb.RegisterTraceServiceServer(g.server, g)
	collectormetricspb.RegisterMetricsServiceServer(g.server, &metricsServiceAdapter{parent: g})

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen otlp grpc %s: %w", addr, err)
	}
	g.listener = ln
	go func() {
		_ = g.server.Serve(ln)
	}()
	return nil
}

// Addr returns the bound listener address, or empty if not started.
func (g *GRPCServer) Addr() string {
	if g.listener == nil {
		return ""
	}
	return g.listener.Addr().String()
}

// Stop gracefully stops the gRPC server.
func (g *GRPCServer) Stop() {
	if g.server != nil {
		g.server.GracefulStop()
	}
}

// Counters returns total spans and metric points ingested over gRPC.
func (g *GRPCServer) Counters() (spans uint64, points uint64) {
	return g.ingestedSpans.Load(), g.ingestedPoints.Load()
}
