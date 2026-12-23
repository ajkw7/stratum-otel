package storage

import (
	"encoding/json"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/stratum-otel/collector/internal/model"
)

// TracesSchema defines the columnar Apache Arrow schema for OpenTelemetry spans.
func TracesSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "trace_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "span_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "parent_span_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "service_name", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "span_name", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "span_kind", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "start_time_ns", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "end_time_ns", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "duration_ns", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "status_code", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "status_message", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "sampling_policy", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "resource_attrs", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "span_attrs", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "events_json", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "node_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "links_json", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
}

// MetricsSchema defines the columnar Apache Arrow schema for OpenTelemetry metric points.
func MetricsSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "timestamp_ns", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "service_name", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "metric_name", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "description", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "unit", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "metric_type", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "value", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "count", Type: arrow.PrimitiveTypes.Uint64, Nullable: false},
		{Name: "sum", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
		{Name: "buckets_json", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "resource_attrs", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "attributes", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "node_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "exp_histogram_json", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
}

// BuildSpansRecord converts a slice of Spans into an Arrow RecordBatch.
// Callers must Release() the returned RecordBatch when done.
func BuildSpansRecord(alloc memory.Allocator, spans []model.Span) arrow.RecordBatch {
	schema := TracesSchema()
	b := array.NewRecordBuilder(alloc, schema)
	defer b.Release()

	for _, sp := range spans {
		b.Field(0).(*array.StringBuilder).Append(sp.TraceID)
		b.Field(1).(*array.StringBuilder).Append(sp.SpanID)
		b.Field(2).(*array.StringBuilder).Append(sp.ParentSpanID)
		b.Field(3).(*array.StringBuilder).Append(sp.ServiceName)
		b.Field(4).(*array.StringBuilder).Append(sp.Name)
		b.Field(5).(*array.StringBuilder).Append(sp.Kind)
		b.Field(6).(*array.Int64Builder).Append(sp.StartTimeUnixNano)
		b.Field(7).(*array.Int64Builder).Append(sp.EndTimeUnixNano)
		b.Field(8).(*array.Int64Builder).Append(sp.DurationNs)
		b.Field(9).(*array.StringBuilder).Append(sp.StatusCode)
		b.Field(10).(*array.StringBuilder).Append(sp.StatusMessage)
		b.Field(11).(*array.StringBuilder).Append(sp.SamplingPolicy)
		b.Field(12).(*array.StringBuilder).Append(marshalJSONOrEmpty(sp.ResourceAttrs))
		b.Field(13).(*array.StringBuilder).Append(marshalJSONOrEmpty(sp.SpanAttrs))
		b.Field(14).(*array.StringBuilder).Append(marshalJSONOrEmpty(sp.Events))
		b.Field(15).(*array.StringBuilder).Append(sp.NodeID)
		b.Field(16).(*array.StringBuilder).Append(marshalJSONOrEmpty(sp.Links))
	}
	return b.NewRecordBatch()
}

// BuildMetricsRecord converts a slice of MetricPoints into an Arrow RecordBatch.
// Callers must Release() the returned RecordBatch when done.
func BuildMetricsRecord(alloc memory.Allocator, points []model.MetricPoint) arrow.RecordBatch {
	schema := MetricsSchema()
	b := array.NewRecordBuilder(alloc, schema)
	defer b.Release()

	for _, p := range points {
		b.Field(0).(*array.Int64Builder).Append(p.TimestampUnixNano)
		b.Field(1).(*array.StringBuilder).Append(p.ServiceName)
		b.Field(2).(*array.StringBuilder).Append(p.Name)
		b.Field(3).(*array.StringBuilder).Append(p.Description)
		b.Field(4).(*array.StringBuilder).Append(p.Unit)
		b.Field(5).(*array.StringBuilder).Append(p.Type)
		b.Field(6).(*array.Float64Builder).Append(p.Value)
		b.Field(7).(*array.Uint64Builder).Append(p.Count)
		b.Field(8).(*array.Float64Builder).Append(p.Sum)
		b.Field(9).(*array.StringBuilder).Append(marshalJSONOrEmpty(p.Buckets))
		b.Field(10).(*array.StringBuilder).Append(marshalJSONOrEmpty(p.ResourceAttrs))
		b.Field(11).(*array.StringBuilder).Append(marshalJSONOrEmpty(p.Attributes))
		b.Field(12).(*array.StringBuilder).Append(p.NodeID)
		b.Field(13).(*array.StringBuilder).Append(marshalJSONOrEmpty(p.ExpHistogram))
	}
	return b.NewRecordBatch()
}

// RecordToSpans decodes an Arrow RecordBatch matching TracesSchema into Spans.
func RecordToSpans(rec arrow.RecordBatch) []model.Span {
	n := int(rec.NumRows())
	if n == 0 {
		return nil
	}
	colIdx := columnIndexMap(rec.Schema())
	out := make([]model.Span, n)

	getStr := func(name string, row int) string {
		idx, ok := colIdx[name]
		if !ok {
			return ""
		}
		arr, ok := rec.Column(idx).(*array.String)
		if !ok || arr.IsNull(row) {
			return ""
		}
		return arr.Value(row)
	}
	getI64 := func(name string, row int) int64 {
		idx, ok := colIdx[name]
		if !ok {
			return 0
		}
		arr, ok := rec.Column(idx).(*array.Int64)
		if !ok || arr.IsNull(row) {
			return 0
		}
		return arr.Value(row)
	}

	for i := 0; i < n; i++ {
		var resAttrs, spanAttrs map[string]string
		var events []model.SpanEvent
		var links []model.SpanLink // files of earlier versions have none
		unmarshalJSON(getStr("resource_attrs", i), &resAttrs)
		unmarshalJSON(getStr("span_attrs", i), &spanAttrs)
		unmarshalJSON(getStr("events_json", i), &events)
		unmarshalJSON(getStr("links_json", i), &links)

		out[i] = model.Span{
			TraceID:           getStr("trace_id", i),
			SpanID:            getStr("span_id", i),
			ParentSpanID:      getStr("parent_span_id", i),
			ServiceName:       getStr("service_name", i),
			Name:              getStr("span_name", i),
			Kind:              getStr("span_kind", i),
			StartTimeUnixNano: getI64("start_time_ns", i),
			EndTimeUnixNano:   getI64("end_time_ns", i),
			DurationNs:        getI64("duration_ns", i),
			StatusCode:        getStr("status_code", i),
			StatusMessage:     getStr("status_message", i),
			SamplingPolicy:    getStr("sampling_policy", i),
			ResourceAttrs:     resAttrs,
			SpanAttrs:         spanAttrs,
			Events:            events,
			Links:             links,
			NodeID:            getStr("node_id", i),
		}
	}
	return out
}

// RecordToMetrics decodes an Arrow RecordBatch matching MetricsSchema into MetricPoints.
func RecordToMetrics(rec arrow.RecordBatch) []model.MetricPoint {
	n := int(rec.NumRows())
	if n == 0 {
		return nil
	}
	colIdx := columnIndexMap(rec.Schema())
	out := make([]model.MetricPoint, n)

	getStr := func(name string, row int) string {
		idx, ok := colIdx[name]
		if !ok {
			return ""
		}
		arr, ok := rec.Column(idx).(*array.String)
		if !ok || arr.IsNull(row) {
			return ""
		}
		return arr.Value(row)
	}
	getI64 := func(name string, row int) int64 {
		idx, ok := colIdx[name]
		if !ok {
			return 0
		}
		arr, ok := rec.Column(idx).(*array.Int64)
		if !ok || arr.IsNull(row) {
			return 0
		}
		return arr.Value(row)
	}
	getF64 := func(name string, row int) float64 {
		idx, ok := colIdx[name]
		if !ok {
			return 0
		}
		arr, ok := rec.Column(idx).(*array.Float64)
		if !ok || arr.IsNull(row) {
			return 0
		}
		return arr.Value(row)
	}
	getU64 := func(name string, row int) uint64 {
		idx, ok := colIdx[name]
		if !ok {
			return 0
		}
		arr, ok := rec.Column(idx).(*array.Uint64)
		if !ok || arr.IsNull(row) {
			return 0
		}
		return arr.Value(row)
	}

	for i := 0; i < n; i++ {
		var resAttrs, attrs map[string]string
		var buckets []model.HistogramBucket
		var expHistogram *model.ExpHistogram // files of earlier versions have none
		unmarshalJSON(getStr("resource_attrs", i), &resAttrs)
		unmarshalJSON(getStr("attributes", i), &attrs)
		unmarshalJSON(getStr("buckets_json", i), &buckets)
		unmarshalJSON(getStr("exp_histogram_json", i), &expHistogram)

		out[i] = model.MetricPoint{
			TimestampUnixNano: getI64("timestamp_ns", i),
			ServiceName:       getStr("service_name", i),
			Name:              getStr("metric_name", i),
			Description:       getStr("description", i),
			Unit:              getStr("unit", i),
			Type:              getStr("metric_type", i),
			Value:             getF64("value", i),
			Count:             getU64("count", i),
			Sum:               getF64("sum", i),
			Buckets:           buckets,
			ExpHistogram:      expHistogram,
			ResourceAttrs:     resAttrs,
			Attributes:        attrs,
			NodeID:            getStr("node_id", i),
		}
	}
	return out
}

func columnIndexMap(schema *arrow.Schema) map[string]int {
	m := make(map[string]int, len(schema.Fields()))
	for i, f := range schema.Fields() {
		m[f.Name] = i
	}
	return m
}

func marshalJSONOrEmpty(v any) string {
	switch t := v.(type) {
	case map[string]string:
		if len(t) == 0 {
			return ""
		}
	case []model.SpanEvent:
		if len(t) == 0 {
			return ""
		}
	case []model.SpanLink:
		if len(t) == 0 {
			return ""
		}
	case *model.ExpHistogram:
		if t == nil {
			return ""
		}
	case []model.HistogramBucket:
		if len(t) == 0 {
			return ""
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

func unmarshalJSON(raw string, dst any) {
	if raw == "" {
		return
	}
	_ = json.Unmarshal([]byte(raw), dst)
}
