package ingest

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/stratum-otel/collector/internal/model"
)

func TestReservationsCountTowardsTheLimit(t *testing.T) {
	buffered := int64(0)
	l := NewMemoryLimiter(100, func() int64 { return buffered })
	reserve := func(n int64) *Reservation {
		t.Helper()
		r, err := l.Reserve(n)
		if err != nil {
			t.Fatalf("%d bytes with %d buffered and %d in flight: %v", n, buffered, l.inFlight, err)
		}
		return r
	}

	big := reserve(500) // nothing else is held, so waiting would not help
	if _, err := l.Reserve(1); err != ErrMemoryFull {
		t.Errorf("above the limit: %v", err)
	}
	big.Release()

	a, b := reserve(40), reserve(40)
	if err := a.Resize(61); err != ErrMemoryFull || a.bytes != 40 {
		t.Errorf("growing past the limit: %v, %d bytes", err, a.bytes)
	}
	if err := a.Resize(60); err != nil {
		t.Errorf("growing to the limit: %v", err)
	}
	a.Release()
	b.Release()

	buffered = 100
	if _, err := l.Reserve(0); err != ErrMemoryFull {
		t.Errorf("full, size unknown: %v", err)
	}
	buffered = 60
	reserve(40).Release()
	if l.inFlight != 0 {
		t.Errorf("%d bytes left after all releases", l.inFlight)
	}
}

func TestFullMemoryIsARetryableErrorAndLosesNothing(t *testing.T) {
	traces := &collectortracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{TraceId: []byte{1}, SpanId: []byte{2}, Name: "op"}}}},
	}}}
	metrics := &collectormetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{Name: "m", Data: &metricspb.Metric_Gauge{
			Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{TimeUnixNano: 1}}},
		}}}}},
	}}}

	// The request fits as it is sent; "nearly full" is only noticed once it is decoded.
	const limit = 10000
	var buffered int64
	rows := 0
	limiter := NewMemoryLimiter(limit, func() int64 { return buffered })
	onTraces := func(_ context.Context, spans []model.Span) { rows += len(spans) }
	onMetrics := func(_ context.Context, points []model.MetricPoint) { rows += len(points) }

	grpcSrv := NewGRPCServer("n", onTraces, onMetrics)
	grpcSrv.LimitMemory(limiter)
	if err := grpcSrv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer grpcSrv.Stop()
	conn, err := grpc.NewClient(grpcSrv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	httpSrv := NewHTTPServer("n", onTraces, onMetrics)
	httpSrv.LimitMemory(limiter)

	post := func(path string, msg proto.Message) *httptest.ResponseRecorder {
		body, err := proto.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		httpSrv.Handler().ServeHTTP(rec, httptest.NewRequest("POST", path, bytes.NewReader(body)))
		return rec
	}
	for _, tc := range []struct {
		name     string
		buffered int64
		grpc     codes.Code
		http     int
		rows     int
	}{
		{"full", limit, codes.Unavailable, http.StatusServiceUnavailable, 0},
		{"nearly full", limit - 100, codes.Unavailable, http.StatusServiceUnavailable, 0},
		{"room again", 0, codes.OK, http.StatusOK, 4},
	} {
		buffered, rows = tc.buffered, 0
		_, terr := collectortracepb.NewTraceServiceClient(conn).Export(context.Background(), traces)
		_, merr := collectormetricspb.NewMetricsServiceClient(conn).Export(context.Background(), metrics)
		if status.Code(terr) != tc.grpc || status.Code(merr) != tc.grpc {
			t.Errorf("%s: grpc: %v, %v", tc.name, terr, merr)
		}
		for path, msg := range map[string]proto.Message{"/v1/traces": traces, "/v1/metrics": metrics} {
			rec := post(path, msg)
			if rec.Code != tc.http || (rec.Header().Get("Retry-After") != "") != (tc.http != http.StatusOK) {
				t.Errorf("%s: %s: got %d %v", tc.name, path, rec.Code, rec.Header())
			}
		}
		if rows != tc.rows {
			t.Errorf("%s: %d rows accepted, want %d", tc.name, rows, tc.rows)
		}
		if limiter.inFlight != 0 {
			t.Errorf("%s: %d bytes were not released", tc.name, limiter.inFlight)
		}
	}
}
