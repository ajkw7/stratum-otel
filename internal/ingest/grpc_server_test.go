package ingest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/stratum-otel/collector/internal/model"
)

func TestOTLPGRPCTracesAndMetrics(t *testing.T) {
	var gotSpans []model.Span
	var gotMetrics []model.MetricPoint

	srv := NewGRPCServer("node-grpc",
		func(ctx context.Context, spans []model.Span) {
			gotSpans = append(gotSpans, spans...)
		},
		func(ctx context.Context, points []model.MetricPoint) {
			gotMetrics = append(gotMetrics, points...)
		},
	)
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	traceClient := collectortracepb.NewTraceServiceClient(conn)
	metricsClient := collectormetricspb.NewMetricsServiceClient(conn)

	_, err = traceClient.Export(context.Background(), &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{
					{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "grpc-svc"}}},
				},
			},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           []byte{1, 2, 3, 4, 5, 6, 7, 8},
					SpanId:            []byte{9, 10, 11, 12},
					Name:              "rpc.Call",
					StartTimeUnixNano: 1000,
					EndTimeUnixNano:   2000,
				}},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("trace export failed: %v", err)
	}

	_, err = metricsClient.Export(context.Background(), &collectormetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{
					{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "grpc-svc"}}},
				},
			},
			ScopeMetrics: []*metricspb.ScopeMetrics{{
				Metrics: []*metricspb.Metric{{
					Name: "grpc.requests",
					Unit: "1",
					Data: &metricspb.Metric_Gauge{
						Gauge: &metricspb.Gauge{
							DataPoints: []*metricspb.NumberDataPoint{{
								TimeUnixNano: 1500,
								Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: 7},
							}},
						},
					},
				}},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("metrics export failed: %v", err)
	}

	if len(gotSpans) != 1 || gotSpans[0].ServiceName != "grpc-svc" || gotSpans[0].Name != "rpc.Call" {
		t.Fatalf("unexpected spans: %+v", gotSpans)
	}
	if len(gotMetrics) != 1 || gotMetrics[0].Name != "grpc.requests" || gotMetrics[0].Value != 7 {
		t.Fatalf("unexpected metrics: %+v", gotMetrics)
	}

	sCnt, mCnt := srv.Counters()
	if sCnt != 1 || mCnt != 1 {
		t.Fatalf("unexpected counters: spans=%d metrics=%d", sCnt, mCnt)
	}
}

func TestGRPCAcceptsGzipAndLargeRequests(t *testing.T) {
	spans := 0
	srv := NewGRPCServer("node-grpc", func(_ context.Context, got []model.Span) { spans += len(got) }, nil)
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := collectortracepb.NewTraceServiceClient(conn)
	request := func(nameBytes int) *collectortracepb.ExportTraceServiceRequest {
		return &collectortracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
			ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{TraceId: []byte{1}, SpanId: []byte{2}, Name: strings.Repeat("x", nameBytes)}}}},
		}}}
	}

	// The client registers no compressor of its own: the server package must have done so.
	if _, err := client.Export(context.Background(), request(10), grpc.UseCompressor("gzip")); err != nil {
		t.Errorf("gzip: %v", err)
	}
	if _, err := client.Export(context.Background(), request(5<<20)); err != nil {
		t.Errorf("5 MiB, above the gRPC default of 4 MiB: %v", err)
	}
	if _, err := client.Export(context.Background(), request(maxOTLPBodyBytes)); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("over the limit: %v", err)
	}
	if spans != 2 {
		t.Errorf("got %d spans", spans)
	}
}

func TestOTLPListenersRequireTheToken(t *testing.T) {
	srv := NewGRPCServer("node-grpc", nil, nil)
	srv.Secure("s3cret", nil)
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	httpSrv := NewHTTPServer("node-http", nil, nil)
	httpSrv.Secure("s3cret", nil)

	for header, ok := range map[string]bool{"": false, "Bearer wrong": false, "s3cret": false, "Bearer s3cret": true} {
		ctx := context.Background()
		req := httptest.NewRequest("POST", "/v1/traces", http.NoBody)
		if header != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", header)
			req.Header.Set("Authorization", header)
		}
		_, terr := collectortracepb.NewTraceServiceClient(conn).Export(ctx, &collectortracepb.ExportTraceServiceRequest{})
		_, merr := collectormetricspb.NewMetricsServiceClient(conn).Export(ctx, &collectormetricspb.ExportMetricsServiceRequest{})
		want := codes.Unauthenticated
		if ok {
			want = codes.OK
		}
		if status.Code(terr) != want || status.Code(merr) != want {
			t.Errorf("grpc %q: %v, %v", header, terr, merr)
		}
		rec := httptest.NewRecorder()
		httpSrv.Handler().ServeHTTP(rec, req)
		if (rec.Code == http.StatusOK) != ok {
			t.Errorf("http %q: got %d", header, rec.Code)
		}
	}
}

func TestStopDoesNotWaitForeverForARequest(t *testing.T) {
	srv := NewGRPCServer("n", nil, nil)
	srv.stopTimeout = 100 * time.Millisecond
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// The request starts, but its message never comes.
	stream, err := conn.NewStream(context.Background(), &grpc.StreamDesc{ClientStreams: true}, collectortracepb.TraceService_Export_FullMethodName)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	stopped := make(chan struct{})
	go func() {
		srv.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("still waiting for the request")
	}
	_ = stream.CloseSend()
}
