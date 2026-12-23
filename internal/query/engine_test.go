package query

import (
	"testing"
	"time"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/storage"
)

func TestQueryEngineTracesMetricsAndServices(t *testing.T) {
	store, err := storage.NewStore(t.TempDir(), config.StorageConfig{
		FlushInterval: time.Hour,
		MaxBatchRows:  1000,
		Compression:   "snappy",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	base := int64(1_700_000_000) * 1e9
	store.AppendSpans([]model.Span{
		// Trace 1: root -> child -> grandchild (contains ERROR on grandchild)
		{
			TraceID:           "tr-1",
			SpanID:            "s1",
			ServiceName:       "api-gateway",
			Name:              "POST /checkout",
			StartTimeUnixNano: base,
			EndTimeUnixNano:   base + 200e6,
			DurationNs:        200e6,
			StatusCode:        "OK",
			SpanAttrs:         map[string]string{"env": "prod"},
		},
		{
			TraceID:           "tr-1",
			SpanID:            "s2",
			ParentSpanID:      "s1",
			ServiceName:       "order-svc",
			Name:              "CreateOrder",
			StartTimeUnixNano: base + 10e6,
			EndTimeUnixNano:   base + 180e6,
			DurationNs:        170e6,
			StatusCode:        "OK",
		},
		{
			TraceID:           "tr-1",
			SpanID:            "s3",
			ParentSpanID:      "s2",
			ServiceName:       "payment-svc",
			Name:              "Charge",
			StartTimeUnixNano: base + 20e6,
			EndTimeUnixNano:   base + 150e6,
			DurationNs:        130e6,
			StatusCode:        "ERROR",
		},
		// Trace 2: fast OK trace
		{
			TraceID:           "tr-2",
			SpanID:            "s4",
			ServiceName:       "api-gateway",
			Name:              "GET /health",
			StartTimeUnixNano: base + 1e9,
			EndTimeUnixNano:   base + 1e9 + 20e6,
			DurationNs:        20e6,
			StatusCode:        "OK",
			SpanAttrs:         map[string]string{"env": "staging"},
		},
	})

	store.AppendMetrics([]model.MetricPoint{
		{TimestampUnixNano: base + 1e9, ServiceName: "api-gateway", Name: "latency", Unit: "ms", Type: "GAUGE", Value: 10},
		{TimestampUnixNano: base + 2e9, ServiceName: "api-gateway", Name: "latency", Unit: "ms", Type: "GAUGE", Value: 30},
		{TimestampUnixNano: base + 3e9, ServiceName: "api-gateway", Name: "latency", Unit: "ms", Type: "GAUGE", Value: 50},
	})

	eng := NewEngine(store, "node-q")

	// 1. QueryTraces filters
	errs, err := eng.QueryTraces(TraceFilter{Status: "ERROR"})
	if err != nil || len(errs) != 1 || errs[0].TraceID != "tr-1" {
		t.Fatalf("status=ERROR filter failed: %+v err=%v", errs, err)
	}
	slow, err := eng.QueryTraces(TraceFilter{MinDurationMs: 100})
	if err != nil || len(slow) != 1 || slow[0].TraceID != "tr-1" {
		t.Fatalf("min_duration_ms filter failed: %+v err=%v", slow, err)
	}
	attr, err := eng.QueryTraces(TraceFilter{AttrKey: "env", AttrValue: "staging"})
	if err != nil || len(attr) != 1 || attr[0].TraceID != "tr-2" {
		t.Fatalf("attr filter failed: %+v err=%v", attr, err)
	}
	svc, err := eng.QueryTraces(TraceFilter{Service: "order-svc"})
	if err != nil || len(svc) != 1 || svc[0].TraceID != "tr-1" {
		t.Fatalf("service filter failed: %+v err=%v", svc, err)
	}

	// Service and time filters select the trace; its summary still covers every span.
	for name, f := range map[string]TraceFilter{
		"service": {Service: "order-svc"},
		"time":    {StartNs: base + 190e6, EndNs: base + 500e6},
	} {
		got, err := eng.QueryTraces(f)
		if err != nil || len(got) != 1 {
			t.Fatalf("%s filter: %+v err=%v", name, got, err)
		}
		if s := got[0]; s.SpanCount != 3 || s.DurationNs != 200e6 || !s.HasError || s.RootService != "api-gateway" || len(s.Services) != 3 {
			t.Fatalf("%s filter summarized part of the trace: %+v", name, s)
		}
	}
	none, err := eng.QueryTraces(TraceFilter{Service: "order-svc", SpanName: "Charge"})
	if err != nil || len(none) != 0 {
		t.Fatalf("span name must match within the filtered service: %+v err=%v", none, err)
	}

	// 2. GetTrace waterfall depth calculation
	detail, err := eng.GetTrace("tr-1")
	if err != nil || detail == nil || len(detail.Spans) != 3 {
		t.Fatalf("GetTrace failed: %+v err=%v", detail, err)
	}
	depths := map[string]int{}
	for _, ws := range detail.Spans {
		depths[ws.Span.SpanID] = ws.Depth
	}
	if depths["s1"] != 0 || depths["s2"] != 1 || depths["s3"] != 2 {
		t.Fatalf("unexpected waterfall depths: %+v", depths)
	}

	// 3. QueryMetrics bucketed aggregations
	for agg, want := range map[string]float64{"avg": 30, "sum": 90, "max": 50, "p95": 48} {
		res, err := eng.QueryMetrics(MetricQuery{Name: "latency", StepSeconds: 15, Aggregation: agg})
		if err != nil || len(res.Series) != 1 || len(res.Series[0].Points) != 1 {
			t.Fatalf("agg=%s unexpected result: %+v err=%v", agg, res, err)
		}
		got := res.Series[0].Points[0].Value
		if got < want-0.01 || got > want+0.01 {
			t.Fatalf("agg=%s got %v want %v", agg, got, want)
		}
	}

	// 4. ServiceOverview RED metrics & edges
	ov, err := eng.ServiceOverview(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(ov.Services) != 3 {
		t.Fatalf("expected 3 services, got %d: %+v", len(ov.Services), ov.Services)
	}
	if len(ov.Edges) != 2 {
		t.Fatalf("expected 2 edges, got %d: %+v", len(ov.Edges), ov.Edges)
	}
}
