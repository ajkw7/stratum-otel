package model

import (
	"testing"

	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

func TestConvertOTLPTraces(t *testing.T) {
	req := &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{
					{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "api-gateway"}}},
				},
			},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           []byte{0x01, 0x02, 0x03, 0x04},
					SpanId:            []byte{0xaa, 0xbb},
					ParentSpanId:      []byte{0x11, 0x22},
					Name:              "GET /orders",
					Kind:              tracepb.Span_SPAN_KIND_SERVER,
					StartTimeUnixNano: 1000,
					EndTimeUnixNano:   5000,
					Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "boom"},
					Attributes: []*commonpb.KeyValue{
						{Key: "http.status_code", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 500}}},
						{Key: "retry", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}}},
					},
				}},
			}},
		}},
	}

	spans := ConvertOTLPTraces(req, "node-1")
	if len(spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(spans))
	}
	sp := spans[0]
	if sp.TraceID != "01020304" || sp.SpanID != "aabb" || sp.ParentSpanID != "1122" {
		t.Fatalf("unexpected ids: %+v", sp)
	}
	if sp.ServiceName != "api-gateway" || sp.Kind != "SERVER" || sp.StatusCode != "ERROR" {
		t.Fatalf("unexpected metadata: %+v", sp)
	}
	if sp.DurationNs != 4000 || sp.SpanAttrs["http.status_code"] != "500" || sp.SpanAttrs["retry"] != "true" {
		t.Fatalf("unexpected duration/attrs: %+v", sp)
	}
}

func TestConvertOTLPMetrics(t *testing.T) {
	sum := 200.0
	req := &collectormetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{
					{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "order-svc"}}},
				},
			},
			ScopeMetrics: []*metricspb.ScopeMetrics{{
				Metrics: []*metricspb.Metric{
					{
						Name: "cpu.usage",
						Unit: "%",
						Data: &metricspb.Metric_Gauge{
							Gauge: &metricspb.Gauge{
								DataPoints: []*metricspb.NumberDataPoint{{
									TimeUnixNano: 2000,
									Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: 42.5},
								}},
							},
						},
					},
					{
						Name: "req.latency",
						Unit: "ms",
						Data: &metricspb.Metric_Histogram{
							Histogram: &metricspb.Histogram{
								DataPoints: []*metricspb.HistogramDataPoint{{
									TimeUnixNano:   3000,
									Count:          4,
									Sum:            &sum,
									ExplicitBounds: []float64{10, 50},
									BucketCounts:   []uint64{1, 2, 1},
								}},
							},
						},
					},
				},
			}},
		}},
	}

	pts := ConvertOTLPMetrics(req, "node-1")
	if len(pts) != 2 {
		t.Fatalf("expected 2 points, got %d", len(pts))
	}
	if pts[0].Type != "GAUGE" || pts[0].Value != 42.5 {
		t.Fatalf("unexpected gauge: %+v", pts[0])
	}
	if pts[1].Type != "HISTOGRAM" || pts[1].Value != 50 || len(pts[1].Buckets) != 3 {
		t.Fatalf("unexpected histogram: %+v", pts[1])
	}
}
