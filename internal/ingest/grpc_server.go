package ingest

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	_ "google.golang.org/grpc/encoding/gzip" // OTLP exporters commonly compress with gzip
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/stratum-otel/collector/internal/auth"
	"github.com/stratum-otel/collector/internal/model"
)

// TraceConsumer handles ingested canonical spans.
type TraceConsumer func(ctx context.Context, spans []model.Span)

// MetricConsumer handles ingested canonical metric points.
type MetricConsumer func(ctx context.Context, points []model.MetricPoint)

// LogConsumer handles ingested canonical log records.
type LogConsumer func(ctx context.Context, records []model.LogRecord)

// GRPCServer accepts OTLP gRPC trace, metric and log export requests.
type GRPCServer struct {
	collectortracepb.UnimplementedTraceServiceServer

	nodeID         string
	onTraces       TraceConsumer
	onMetrics      MetricConsumer
	onLogs         LogConsumer // nil refuses logs
	server         *grpc.Server
	token          string
	tlsConfig      *tls.Config
	memory         *MemoryLimiter
	listener       net.Listener
	stopTimeout    time.Duration
	ingestedSpans  atomic.Uint64
	ingestedPoints atomic.Uint64
}

// NewGRPCServer creates an OTLP gRPC server.
func NewGRPCServer(nodeID string, onTraces TraceConsumer, onMetrics MetricConsumer) *GRPCServer {
	gs := &GRPCServer{
		nodeID:      nodeID,
		onTraces:    onTraces,
		onMetrics:   onMetrics,
		stopTimeout: 5 * time.Second,
	}
	gs.server = gs.newServer()
	return gs
}

// Secure requires token from clients when it is non-empty and serves TLS when tlsCfg is non-nil.
// Call it before Start.
func (g *GRPCServer) Secure(token string, tlsCfg *tls.Config) {
	g.token = token
	g.tlsConfig = tlsCfg
}

// LimitMemory makes the server refuse data with the retryable code Unavailable while limiter is
// full. Call it before Start.
func (g *GRPCServer) LimitMemory(limiter *MemoryLimiter) {
	g.memory = limiter
}

// AcceptLogs makes the server offer the OTLP logs service. Call it before Start.
func (g *GRPCServer) AcceptLogs(onLogs LogConsumer) {
	g.onLogs = onLogs
}

func (g *GRPCServer) newServer() *grpc.Server {
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxOTLPBodyBytes),
		grpc.UnaryInterceptor(auth.UnaryInterceptor(g.token)),
		grpc.WaitForHandlers(true), // so that nothing is ingested after Stop
	}
	if g.tlsConfig != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(g.tlsConfig)))
	}
	srv := grpc.NewServer(opts...)
	collectortracepb.RegisterTraceServiceServer(srv, g)
	collectormetricspb.RegisterMetricsServiceServer(srv, &metricsServiceAdapter{parent: g})
	if g.onLogs != nil {
		collectorlogspb.RegisterLogsServiceServer(srv, &logsServiceAdapter{parent: g})
	}
	return srv
}

// Export implements OTLP TraceService.Export.
func (g *GRPCServer) Export(ctx context.Context, req *collectortracepb.ExportTraceServiceRequest) (*collectortracepb.ExportTraceServiceResponse, error) {
	reserved, err := g.memory.Reserve(int64(proto.Size(req)))
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	defer reserved.Release()
	spans := model.ConvertOTLPTraces(req, g.nodeID)
	if err := reserved.Resize(model.ApproxBytes(spans)); err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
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
	reserved, err := m.parent.memory.Reserve(int64(proto.Size(req)))
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	defer reserved.Release()
	pts := model.ConvertOTLPMetrics(req, m.parent.nodeID)
	if err := reserved.Resize(model.ApproxBytes(pts)); err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if len(pts) > 0 {
		m.parent.ingestedPoints.Add(uint64(len(pts)))
		if m.parent.onMetrics != nil {
			m.parent.onMetrics(ctx, pts)
		}
	}
	return &collectormetricspb.ExportMetricsServiceResponse{}, nil
}

// logsServiceAdapter does for logs what metricsServiceAdapter does for metrics.
type logsServiceAdapter struct {
	collectorlogspb.UnimplementedLogsServiceServer
	parent *GRPCServer
}

func (l *logsServiceAdapter) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	reserved, err := l.parent.memory.Reserve(int64(proto.Size(req)))
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	defer reserved.Release()
	records := model.ConvertOTLPLogs(req, l.parent.nodeID, time.Now())
	if err := reserved.Resize(model.ApproxBytes(records)); err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if len(records) > 0 {
		l.parent.onLogs(ctx, records)
	}
	return &collectorlogspb.ExportLogsServiceResponse{}, nil
}

// Start binds addr and starts serving OTLP gRPC traffic asynchronously.
func (g *GRPCServer) Start(addr string) error {
	g.server = g.newServer() // picks up the settings made since NewGRPCServer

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

// Stop stops the gRPC server. Requests in progress get up to stopTimeout to finish.
func (g *GRPCServer) Stop() {
	if g.server == nil {
		return
	}
	force := time.AfterFunc(g.stopTimeout, g.server.Stop)
	defer force.Stop()
	g.server.GracefulStop()
}

// Counters returns total spans and metric points ingested over gRPC.
func (g *GRPCServer) Counters() (spans uint64, points uint64) {
	return g.ingestedSpans.Load(), g.ingestedPoints.Load()
}
