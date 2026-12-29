package model

import (
	"cmp"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"time"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// ConvertOTLPTraces converts an OTLP ExportTraceServiceRequest into canonical Spans.
func ConvertOTLPTraces(req *collectortracepb.ExportTraceServiceRequest, nodeID string) []Span {
	if req == nil {
		return nil
	}
	var out []Span
	for _, rs := range req.GetResourceSpans() {
		resAttrs := convertAttributes(rs.GetResource().GetAttributes())
		serviceName := resAttrs["service.name"]
		if serviceName == "" {
			serviceName = "unknown"
		}
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				startNs := int64(sp.GetStartTimeUnixNano())
				endNs := int64(sp.GetEndTimeUnixNano())
				dur := endNs - startNs
				if dur < 0 {
					dur = 0
				}
				var events []SpanEvent
				if len(sp.GetEvents()) > 0 {
					events = make([]SpanEvent, 0, len(sp.GetEvents()))
					for _, ev := range sp.GetEvents() {
						events = append(events, SpanEvent{
							TimeUnixNano: int64(ev.GetTimeUnixNano()),
							Name:         ev.GetName(),
							Attributes:   convertAttributes(ev.GetAttributes()),
						})
					}
				}
				var links []SpanLink
				for _, link := range sp.GetLinks() {
					links = append(links, SpanLink{
						TraceID:    hex.EncodeToString(link.GetTraceId()),
						SpanID:     hex.EncodeToString(link.GetSpanId()),
						TraceState: link.GetTraceState(),
						Attributes: convertAttributes(link.GetAttributes()),
					})
				}
				out = append(out, Span{
					TraceID:           hex.EncodeToString(sp.GetTraceId()),
					SpanID:            hex.EncodeToString(sp.GetSpanId()),
					ParentSpanID:      hex.EncodeToString(sp.GetParentSpanId()),
					ServiceName:       serviceName,
					Name:              sp.GetName(),
					Kind:              spanKindString(sp.GetKind()),
					StartTimeUnixNano: startNs,
					EndTimeUnixNano:   endNs,
					DurationNs:        dur,
					StatusCode:        statusCodeString(sp.GetStatus().GetCode()),
					StatusMessage:     sp.GetStatus().GetMessage(),
					ResourceAttrs:     cloneMap(resAttrs),
					SpanAttrs:         convertAttributes(sp.GetAttributes()),
					Events:            events,
					Links:             links,
					NodeID:            nodeID,
				})
			}
		}
	}
	return out
}

// ConvertOTLPMetrics converts an OTLP ExportMetricsServiceRequest into canonical MetricPoints.
func ConvertOTLPMetrics(req *collectormetricspb.ExportMetricsServiceRequest, nodeID string) []MetricPoint {
	if req == nil {
		return nil
	}
	var out []MetricPoint
	for _, rm := range req.GetResourceMetrics() {
		resAttrs := convertAttributes(rm.GetResource().GetAttributes())
		serviceName := resAttrs["service.name"]
		if serviceName == "" {
			serviceName = "unknown"
		}
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				name := m.GetName()
				desc := m.GetDescription()
				unit := m.GetUnit()

				switch data := m.GetData().(type) {
				case *metricspb.Metric_Gauge:
					for _, dp := range data.Gauge.GetDataPoints() {
						if noRecordedValue(dp) {
							continue
						}
						out = append(out, MetricPoint{
							TimestampUnixNano: int64(dp.GetTimeUnixNano()),
							ServiceName:       serviceName,
							Name:              name,
							Description:       desc,
							Unit:              unit,
							Type:              "GAUGE",
							Value:             numberValue(dp),
							ResourceAttrs:     cloneMap(resAttrs),
							Attributes:        convertAttributes(dp.GetAttributes()),
							NodeID:            nodeID,
						})
					}
				case *metricspb.Metric_Sum:
					for _, dp := range data.Sum.GetDataPoints() {
						if noRecordedValue(dp) {
							continue
						}
						out = append(out, MetricPoint{
							TimestampUnixNano: int64(dp.GetTimeUnixNano()),
							ServiceName:       serviceName,
							Name:              name,
							Description:       desc,
							Unit:              unit,
							Type:              "SUM",
							Value:             numberValue(dp),
							ResourceAttrs:     cloneMap(resAttrs),
							Attributes:        convertAttributes(dp.GetAttributes()),
							NodeID:            nodeID,
						})
					}
				case *metricspb.Metric_Histogram:
					for _, dp := range data.Histogram.GetDataPoints() {
						if noRecordedValue(dp) {
							continue
						}
						cnt := dp.GetCount()
						sum := dp.GetSum()
						avg := 0.0
						if cnt > 0 {
							avg = sum / float64(cnt)
						}
						bounds := dp.GetExplicitBounds()
						counts := dp.GetBucketCounts()
						var buckets []HistogramBucket
						for i, c := range counts {
							ub := 0.0
							if i < len(bounds) {
								ub = bounds[i]
							} else {
								ub = -1 // +Inf sentinel for JSON serialization
							}
							buckets = append(buckets, HistogramBucket{
								UpperBound: ub,
								Count:      c,
							})
						}
						out = append(out, MetricPoint{
							TimestampUnixNano: int64(dp.GetTimeUnixNano()),
							ServiceName:       serviceName,
							Name:              name,
							Description:       desc,
							Unit:              unit,
							Type:              "HISTOGRAM",
							Value:             avg,
							Count:             cnt,
							Sum:               sum,
							Buckets:           buckets,
							ResourceAttrs:     cloneMap(resAttrs),
							Attributes:        convertAttributes(dp.GetAttributes()),
							NodeID:            nodeID,
						})
					}
				case *metricspb.Metric_ExponentialHistogram:
					for _, dp := range data.ExponentialHistogram.GetDataPoints() {
						if noRecordedValue(dp) {
							continue
						}
						avg := 0.0
						if dp.GetCount() > 0 {
							avg = dp.GetSum() / float64(dp.GetCount())
						}
						out = append(out, MetricPoint{
							TimestampUnixNano: int64(dp.GetTimeUnixNano()),
							ServiceName:       serviceName,
							Name:              name,
							Description:       desc,
							Unit:              unit,
							Type:              "EXPONENTIAL_HISTOGRAM",
							Value:             avg,
							Count:             dp.GetCount(),
							Sum:               dp.GetSum(),
							ExpHistogram: &ExpHistogram{
								Scale:         dp.GetScale(),
								ZeroCount:     dp.GetZeroCount(),
								ZeroThreshold: dp.GetZeroThreshold(),
								Positive:      ExpBuckets{dp.GetPositive().GetOffset(), dp.GetPositive().GetBucketCounts()},
								Negative:      ExpBuckets{dp.GetNegative().GetOffset(), dp.GetNegative().GetBucketCounts()},
							},
							ResourceAttrs: cloneMap(resAttrs),
							Attributes:    convertAttributes(dp.GetAttributes()),
							NodeID:        nodeID,
						})
					}
				case *metricspb.Metric_Summary:
					for _, dp := range data.Summary.GetDataPoints() {
						if noRecordedValue(dp) {
							continue
						}
						cnt := dp.GetCount()
						sum := dp.GetSum()
						avg := 0.0
						if cnt > 0 {
							avg = sum / float64(cnt)
						}
						out = append(out, MetricPoint{
							TimestampUnixNano: int64(dp.GetTimeUnixNano()),
							ServiceName:       serviceName,
							Name:              name,
							Description:       desc,
							Unit:              unit,
							Type:              "SUMMARY",
							Value:             avg,
							Count:             cnt,
							Sum:               sum,
							ResourceAttrs:     cloneMap(resAttrs),
							Attributes:        convertAttributes(dp.GetAttributes()),
							NodeID:            nodeID,
						})
					}
				}
			}
		}
	}
	return out
}

// ConvertOTLPLogs converts an OTLP ExportLogsServiceRequest received at now into canonical
// LogRecords.
func ConvertOTLPLogs(req *collectorlogspb.ExportLogsServiceRequest, nodeID string, now time.Time) []LogRecord {
	var out []LogRecord
	for _, rl := range req.GetResourceLogs() {
		resAttrs := convertAttributes(rl.GetResource().GetAttributes())
		serviceName := resAttrs["service.name"]
		if serviceName == "" {
			serviceName = "unknown"
		}
		for _, sl := range rl.GetScopeLogs() {
			for _, rec := range sl.GetLogRecords() {
				observed := int64(rec.GetObservedTimeUnixNano())
				out = append(out, LogRecord{
					TimestampUnixNano: cmp.Or(int64(rec.GetTimeUnixNano()), observed, now.UnixNano()),
					ObservedUnixNano:  observed,
					ServiceName:       serviceName,
					SeverityNumber:    int32(rec.GetSeverityNumber()),
					SeverityText:      rec.GetSeverityText(),
					Body:              anyValueString(rec.GetBody()),
					EventName:         rec.GetEventName(),
					TraceID:           hex.EncodeToString(rec.GetTraceId()),
					SpanID:            hex.EncodeToString(rec.GetSpanId()),
					ResourceAttrs:     cloneMap(resAttrs),
					Attributes:        convertAttributes(rec.GetAttributes()),
					NodeID:            nodeID,
				})
			}
		}
	}
	return out
}

// noRecordedValue reports whether dp only marks that its series has no value at that time, as
// receivers send when a series ends.
func noRecordedValue(dp interface{ GetFlags() uint32 }) bool {
	return dp.GetFlags()&uint32(metricspb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) != 0
}

func numberValue(dp *metricspb.NumberDataPoint) float64 {
	if dp == nil {
		return 0
	}
	switch v := dp.GetValue().(type) {
	case *metricspb.NumberDataPoint_AsDouble:
		return v.AsDouble
	case *metricspb.NumberDataPoint_AsInt:
		return float64(v.AsInt)
	default:
		return 0
	}
}

func convertAttributes(kvs []*commonpb.KeyValue) map[string]string {
	if len(kvs) == 0 {
		return nil
	}
	m := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		if kv == nil {
			continue
		}
		m[kv.GetKey()] = anyValueString(kv.GetValue())
	}
	return m
}

func anyValueString(v *commonpb.AnyValue) string {
	if v == nil {
		return ""
	}
	switch val := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return val.StringValue
	case *commonpb.AnyValue_IntValue:
		return strconv.FormatInt(val.IntValue, 10)
	case *commonpb.AnyValue_DoubleValue:
		return strconv.FormatFloat(val.DoubleValue, 'f', -1, 64)
	case *commonpb.AnyValue_BoolValue:
		return strconv.FormatBool(val.BoolValue)
	case *commonpb.AnyValue_BytesValue:
		return hex.EncodeToString(val.BytesValue)
	case *commonpb.AnyValue_ArrayValue:
		items := make([]string, 0, len(val.ArrayValue.GetValues()))
		for _, elem := range val.ArrayValue.GetValues() {
			items = append(items, anyValueString(elem))
		}
		b, _ := json.Marshal(items)
		return string(b)
	case *commonpb.AnyValue_KvlistValue:
		b, _ := json.Marshal(convertAttributes(val.KvlistValue.GetValues()))
		return string(b)
	default:
		return ""
	}
}

func spanKindString(k tracepb.Span_SpanKind) string {
	switch k {
	case tracepb.Span_SPAN_KIND_INTERNAL:
		return "INTERNAL"
	case tracepb.Span_SPAN_KIND_SERVER:
		return "SERVER"
	case tracepb.Span_SPAN_KIND_CLIENT:
		return "CLIENT"
	case tracepb.Span_SPAN_KIND_PRODUCER:
		return "PRODUCER"
	case tracepb.Span_SPAN_KIND_CONSUMER:
		return "CONSUMER"
	default:
		return "UNSPECIFIED"
	}
}

func statusCodeString(c tracepb.Status_StatusCode) string {
	switch c {
	case tracepb.Status_STATUS_CODE_OK:
		return "OK"
	case tracepb.Status_STATUS_CODE_ERROR:
		return "ERROR"
	default:
		return "UNSET"
	}
}

func cloneMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
