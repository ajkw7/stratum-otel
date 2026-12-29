package storage

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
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

// blockDir makes every write below dir fail until the returned function is called.
func blockDir(t *testing.T, dir string) (unblock func()) {
	t.Helper()
	if err := os.WriteFile(dir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := os.Remove(dir); err != nil {
			t.Fatal(err)
		}
	}
}

func TestFailedWritesAreRequeued(t *testing.T) {
	dir := t.TempDir()
	st, err := NewStore(dir, config.StorageConfig{FlushInterval: time.Hour, MaxBatchRows: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	unblock := blockDir(t, filepath.Join(dir, "traces"))

	now := time.Now().UnixNano()
	span := func(i int) model.Span {
		return model.Span{TraceID: fmt.Sprintf("t%d", i), SpanID: "s", StartTimeUnixNano: now, EndTimeUnixNano: now}
	}
	// Reaches MaxBatchRows, so the write is attempted here and fails.
	st.AppendSpans([]model.Span{span(1), span(2)})
	st.AppendMetrics([]model.MetricPoint{{TimestampUnixNano: now, Name: "m", Value: 1}})
	if got, _ := st.QuerySpans(SpanFilter{}); len(got) != 2 {
		t.Fatalf("expected the failed batch to stay queryable, got %d spans", len(got))
	}
	if st.Stats().FlushErrors != 1 {
		t.Fatalf("expected 1 flush error, got %+v", st.Stats())
	}

	// A span write failure must not hold back metrics.
	trRows, mRows, err := st.FlushNow()
	if err == nil || trRows != 0 || mRows != 1 {
		t.Fatalf("expected only metrics to flush, got tr=%d m=%d err=%v", trRows, mRows, err)
	}

	unblock()
	trRows, _, err = st.FlushNow()
	if err != nil || trRows != 2 {
		t.Fatalf("expected the retry to write 2 spans, got %d err=%v", trRows, err)
	}
	stats := st.Stats()
	if stats.TraceRowsDisk != 2 || stats.MetricRowsDisk != 1 || stats.TraceRowsBuffered != 0 || stats.TraceRowsDropped != 0 {
		t.Fatalf("unexpected stats after retry: %+v", stats)
	}
}

func TestRequeuedRowsAreBounded(t *testing.T) {
	dir := t.TempDir()
	st, err := NewStore(dir, config.StorageConfig{FlushInterval: time.Hour, MaxBatchRows: 2})
	if err != nil {
		t.Fatal(err)
	}
	unblock := blockDir(t, filepath.Join(dir, "metrics"))

	limit := 2 * maxBufferedBatches
	for i := 0; i < limit+5; i++ {
		st.AppendMetrics([]model.MetricPoint{{TimestampUnixNano: int64(i + 1), Name: "m", Value: float64(i)}})
	}
	pts, _ := st.QueryMetrics(MetricFilter{})
	if len(pts) != limit || pts[0].Value != 5 {
		t.Fatalf("expected the newest %d points, got %d starting at %+v", limit, len(pts), pts[0])
	}
	if got := st.Stats().MetricRowsDropped; got != 5 {
		t.Fatalf("expected 5 dropped rows, got %d", got)
	}
	unblock()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBufferedBytesFollowTheRows(t *testing.T) {
	dir := t.TempDir()
	st, err := NewStore(dir, config.StorageConfig{FlushInterval: time.Hour, MaxBatchRows: 2})
	if err != nil {
		t.Fatal(err)
	}
	span := model.Span{TraceID: "t", SpanID: "s", SpanAttrs: map[string]string{"k": "v"}, StartTimeUnixNano: 1, EndTimeUnixNano: 2}
	point := model.MetricPoint{Name: "m", TimestampUnixNano: 1}
	st.AppendSpans([]model.Span{span})
	st.AppendMetrics([]model.MetricPoint{point})
	if got, want := st.BufferedBytes(), span.ApproxBytes()+point.ApproxBytes(); got != want {
		t.Errorf("buffered: got %d, want %d", got, want)
	}
	if _, _, err := st.FlushNow(); err != nil || st.BufferedBytes() != 0 {
		t.Errorf("flushed: %d bytes, %v", st.BufferedBytes(), err)
	}

	// Rows whose write failed still count, and those dropped for lack of room do not.
	if err := os.RemoveAll(filepath.Join(dir, "metrics")); err != nil {
		t.Fatal(err)
	}
	unblock := blockDir(t, filepath.Join(dir, "metrics"))
	limit := 2 * maxBufferedBatches
	for range limit + 5 {
		st.AppendMetrics([]model.MetricPoint{point})
	}
	if got, want := st.BufferedBytes(), int64(limit)*point.ApproxBytes(); got != want {
		t.Errorf("while writes fail: got %d, want %d", got, want)
	}
	unblock()
	if err := st.Close(); err != nil || st.BufferedBytes() != 0 {
		t.Errorf("closed: %d bytes, %v", st.BufferedBytes(), err)
	}
}

func TestQueriesDuringFlushesSeeEveryRowOnce(t *testing.T) {
	for _, failing := range []bool{false, true} {
		t.Run(fmt.Sprintf("failing=%v", failing), func(t *testing.T) {
			dir := t.TempDir()
			st, err := NewStore(dir, config.StorageConfig{FlushInterval: time.Hour, MaxBatchRows: 100000})
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			if failing {
				defer blockDir(t, filepath.Join(dir, "metrics"))()
			}
			const batch, rounds = 2000, 10
			for round := 1; round <= rounds; round++ {
				pts := make([]model.MetricPoint, batch)
				for i := range pts {
					pts[i] = model.MetricPoint{TimestampUnixNano: 1, Name: "m", Value: float64(i)}
				}
				st.AppendMetrics(pts)
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, _, err := st.FlushNow()
					if (err != nil) != failing {
						t.Errorf("flush: %v", err)
					}
				}()
				for running := true; running; {
					select {
					case <-done:
						running = false
					default:
					}
					if got, _ := st.QueryMetrics(MetricFilter{}); len(got) != round*batch {
						t.Fatalf("round %d: saw %d rows, want %d", round, len(got), round*batch)
					}
					if s := st.Stats(); s.MetricRowsDisk+int64(s.MetricRowsBuffered) != int64(round*batch) {
						t.Fatalf("round %d: %d rows on disk and %d buffered", round, s.MetricRowsDisk, s.MetricRowsBuffered)
					}
				}
			}
		})
	}
}
