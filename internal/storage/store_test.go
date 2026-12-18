package storage

import (
	"bytes"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
)

func TestParquetPersistenceAndArrowIPC(t *testing.T) {
	dir := t.TempDir()
	cfg := config.StorageConfig{
		FlushInterval: time.Hour,
		MaxBatchRows:  1000,
		Compression:   "snappy",
	}

	st, err := NewStore(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UnixNano()
	st.AppendSpans([]model.Span{
		{
			TraceID:           "t1",
			SpanID:            "s1",
			ServiceName:       "api-gateway",
			Name:              "GET /items",
			Kind:              "SERVER",
			StartTimeUnixNano: now,
			EndTimeUnixNano:   now + 40e6,
			DurationNs:        40e6,
			StatusCode:        "OK",
			SamplingPolicy:    "probabilistic",
			SpanAttrs:         map[string]string{"http.method": "GET"},
			ResourceAttrs:     map[string]string{"service.name": "api-gateway"},
			NodeID:            "node-1",
		},
	})
	st.AppendMetrics([]model.MetricPoint{
		{
			TimestampUnixNano: now,
			ServiceName:       "api-gateway",
			Name:              "http.server.request.duration",
			Unit:              "ms",
			Type:              "GAUGE",
			Value:             42.5,
			NodeID:            "node-1",
		},
	})

	trRows, mRows, err := st.FlushNow()
	if err != nil || trRows != 1 || mRows != 1 {
		t.Fatalf("flush failed: tr=%d m=%d err=%v", trRows, mRows, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen store from disk and verify Parquet segments are recovered.
	st2, err := NewStore(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	spans, err := st2.QuerySpans(SpanFilter{Service: "api-gateway"})
	if err != nil || len(spans) != 1 || spans[0].TraceID != "t1" {
		t.Fatalf("expected 1 recovered span, got %+v (err=%v)", spans, err)
	}

	pts, err := st2.QueryMetrics(MetricFilter{Name: "http.server.request.duration"})
	if err != nil || len(pts) != 1 || pts[0].Value != 42.5 {
		t.Fatalf("expected 1 recovered metric, got %+v (err=%v)", pts, err)
	}

	// Verify Arrow IPC stream export decodes cleanly with zero leaked bytes.
	var ipcBuf bytes.Buffer
	if err := st2.ExportTracesArrow(&ipcBuf, SpanFilter{}); err != nil {
		t.Fatal(err)
	}
	checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer checked.AssertSize(t, 0)

	reader, err := ipc.NewReader(&ipcBuf, ipc.WithAllocator(checked))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()

	rows := int64(0)
	for reader.Next() {
		rows += reader.RecordBatch().NumRows()
	}
	if err := reader.Err(); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("expected 1 row in Arrow IPC stream, got %d", rows)
	}
}
