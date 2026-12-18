package ingest

import (
	"context"
	"testing"

	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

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
