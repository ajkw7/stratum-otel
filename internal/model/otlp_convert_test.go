package model

import (
	"reflect"
	"testing"
	"time"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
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

func text(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}

func TestConvertSpanLinks(t *testing.T) {
	spans := ConvertOTLPTraces(&collectortracepb.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{
			TraceId: []byte{1}, SpanId: []byte{2},
			Links: []*tracepb.Span_Link{
				{TraceId: []byte{0xab}, SpanId: []byte{0xcd}, TraceState: "k=v", Attributes: []*commonpb.KeyValue{{Key: "why", Value: text("batch")}}},
				{TraceId: []byte{3}, SpanId: []byte{4}},
			},
		}}}},
	}}}, "n")
	want := []SpanLink{{TraceID: "ab", SpanID: "cd", TraceState: "k=v", Attributes: map[string]string{"why": "batch"}}, {TraceID: "03", SpanID: "04"}}
	if len(spans) != 1 || !reflect.DeepEqual(spans[0].Links, want) {
		t.Fatalf("got %+v", spans)
	}
}

func TestConvertExponentialHistogram(t *testing.T) {
	sum := 30.0
	pts := ConvertOTLPMetrics(&collectormetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{Name: "h", Data: &metricspb.Metric_ExponentialHistogram{
			ExponentialHistogram: &metricspb.ExponentialHistogram{DataPoints: []*metricspb.ExponentialHistogramDataPoint{
				{
					TimeUnixNano: 5, Count: 6, Sum: &sum, Scale: -2, ZeroCount: 1, ZeroThreshold: 0.5,
					Positive: &metricspb.ExponentialHistogramDataPoint_Buckets{Offset: -3, BucketCounts: []uint64{1, 0, 3}},
					Negative: &metricspb.ExponentialHistogramDataPoint_Buckets{Offset: 2, BucketCounts: []uint64{1}},
				},
				{TimeUnixNano: 6}, // empty
			}},
		}}}}},
	}}}, "n")
	if len(pts) != 2 {
		t.Fatalf("got %d points", len(pts))
	}
	want := &ExpHistogram{Scale: -2, ZeroCount: 1, ZeroThreshold: 0.5, Positive: ExpBuckets{-3, []uint64{1, 0, 3}}, Negative: ExpBuckets{2, []uint64{1}}}
	if p := pts[0]; p.Type != "EXPONENTIAL_HISTOGRAM" || p.Value != 5 || p.Count != 6 || p.Sum != 30 || !reflect.DeepEqual(p.ExpHistogram, want) {
		t.Errorf("got %+v %+v", p, p.ExpHistogram)
	}
	if pts[1].Value != 0 {
		t.Errorf("empty: got %+v", pts[1])
	}
}

func TestConvertOTLPLogs(t *testing.T) {
	now := time.Unix(100, 0)
	logs := ConvertOTLPLogs(&collectorlogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{Key: "service.name", Value: text("svc")}}},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{
			{
				TimeUnixNano: 7, ObservedTimeUnixNano: 8, SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, SeverityText: "Error",
				Body: text("boom"), EventName: "ev", TraceId: []byte{0xab}, SpanId: []byte{0xcd},
				Attributes: []*commonpb.KeyValue{{Key: "k", Value: text("v")}},
			},
			{ObservedTimeUnixNano: 9},
			{},
		}}},
	}}}, "n", now)
	if len(logs) != 3 {
		t.Fatalf("got %d records", len(logs))
	}
	want := LogRecord{
		TimestampUnixNano: 7, ObservedUnixNano: 8, ServiceName: "svc", SeverityNumber: 17, SeverityText: "Error", Body: "boom",
		EventName: "ev", TraceID: "ab", SpanID: "cd", NodeID: "n",
		ResourceAttrs: map[string]string{"service.name": "svc"}, Attributes: map[string]string{"k": "v"},
	}
	if !reflect.DeepEqual(logs[0], want) {
		t.Errorf("got %+v", logs[0])
	}
	if logs[1].TimestampUnixNano != 9 || logs[2].TimestampUnixNano != now.UnixNano() {
		t.Errorf("times without a source time: %d, %d", logs[1].TimestampUnixNano, logs[2].TimestampUnixNano)
	}
}

func TestPointsWithoutARecordedValueAreSkipped(t *testing.T) {
	flags := uint32(metricspb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK)
	req := &collectormetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{
			{Name: "gauge", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{
				{Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: 5}}, {Flags: flags},
			}}}},
			{Name: "sum", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{DataPoints: []*metricspb.NumberDataPoint{{Flags: flags}}}}},
			{Name: "histogram", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{DataPoints: []*metricspb.HistogramDataPoint{{Flags: flags}}}}},
			{Name: "exponential", Data: &metricspb.Metric_ExponentialHistogram{ExponentialHistogram: &metricspb.ExponentialHistogram{
				DataPoints: []*metricspb.ExponentialHistogramDataPoint{{Flags: flags}},
			}}},
			{Name: "summary", Data: &metricspb.Metric_Summary{Summary: &metricspb.Summary{DataPoints: []*metricspb.SummaryDataPoint{{Flags: flags}}}}},
		}}},
	}}}
	pts := ConvertOTLPMetrics(req, "n")
	if len(pts) != 1 || pts[0].Value != 5 {
		t.Fatalf("got %+v", pts)
	}
}
