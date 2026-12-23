package storage

import (
	"bytes"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
)

func TestLinksAndExponentialHistogramsAreStored(t *testing.T) {
	dir := t.TempDir()
	st := openStore(t, dir, config.StorageConfig{})
	span := model.Span{TraceID: "t", SpanID: "s", StartTimeUnixNano: 1, EndTimeUnixNano: 2,
		Links: []model.SpanLink{{TraceID: "other", SpanID: "x", TraceState: "a=b", Attributes: map[string]string{"k": "v"}}}}
	point := model.MetricPoint{Name: "h", TimestampUnixNano: 1, Type: "EXPONENTIAL_HISTOGRAM", Count: 3,
		ExpHistogram: &model.ExpHistogram{Scale: 3, ZeroCount: 1, Positive: model.ExpBuckets{Offset: -4, Counts: []uint64{2, 1}}}}
	st.AppendSpans([]model.Span{span})
	st.AppendMetrics([]model.MetricPoint{point, {Name: "plain", TimestampUnixNano: 1}})
	if _, _, err := st.FlushNow(); err != nil {
		t.Fatal(err)
	}
	st = openStore(t, crash(t, dir), config.StorageConfig{})
	if spans, _ := st.QuerySpans(SpanFilter{}); len(spans) != 1 || !reflect.DeepEqual(spans[0], span) {
		t.Errorf("got %+v", spans)
	}
	points, _ := st.QueryMetrics(MetricFilter{})
	if len(points) != 2 || !reflect.DeepEqual(points[0], point) || points[1].ExpHistogram != nil {
		t.Errorf("got %+v", points)
	}
}

// Earlier versions wrote files without the last column of each table.
func TestFilesWithoutTheNewColumnsAreRead(t *testing.T) {
	dir := t.TempDir()
	write := func(kind string, rec arrow.RecordBatch) {
		n := int(rec.NumCols()) - 1
		old := array.NewRecordBatch(arrow.NewSchema(rec.Schema().Fields()[:n], nil), rec.Columns()[:n], rec.NumRows())
		if _, err := WriteParquet(filepath.Join(dir, kind, "2024-05-06", "part-1700000000000-1.parquet"), old, "snappy", nil); err != nil {
			t.Fatal(err)
		}
	}
	span := model.Span{TraceID: "t", SpanID: "s", NodeID: "n", StartTimeUnixNano: 1, EndTimeUnixNano: 2}
	point := model.MetricPoint{Name: "m", NodeID: "n", TimestampUnixNano: 1, Value: 3}
	write("traces", BuildSpansRecord(memory.DefaultAllocator, []model.Span{span}))
	write("metrics", BuildMetricsRecord(memory.DefaultAllocator, []model.MetricPoint{point}))

	st := openStore(t, dir, config.StorageConfig{})
	if spans, _ := st.QuerySpans(SpanFilter{TraceID: "t"}); len(spans) != 1 || !reflect.DeepEqual(spans[0], span) {
		t.Errorf("got %+v", spans)
	}
	if points, _ := st.QueryMetrics(MetricFilter{Name: "m"}); len(points) != 1 || !reflect.DeepEqual(points[0], point) {
		t.Errorf("got %+v", points)
	}
}

func TestLogsAreStoredAndFiltered(t *testing.T) {
	dir := t.TempDir()
	st := openStore(t, dir, config.StorageConfig{Compaction: true, Retention: time.Hour})
	records := []model.LogRecord{
		{TimestampUnixNano: 10, ObservedUnixNano: 11, ServiceName: "a", SeverityNumber: 9, SeverityText: "INFO", Body: "started",
			EventName: "e", TraceID: "t1", SpanID: "s1", NodeID: "n", Attributes: map[string]string{"k": "v"}, ResourceAttrs: map[string]string{"r": "x"}},
		{TimestampUnixNano: 20, ServiceName: "b", SeverityNumber: 17, Body: "Connection REFUSED"},
	}
	for _, r := range records {
		st.AppendLogs([]model.LogRecord{r})
		if n, err := st.Flush(); err != nil || n.Logs != 1 {
			t.Fatal(n, err)
		}
	}
	st.AppendLogs([]model.LogRecord{{TimestampUnixNano: 30, ServiceName: "a", Body: "in memory"}})

	for name, tc := range map[string]struct {
		filter LogFilter
		want   []int64
	}{
		"all":      {LogFilter{}, []int64{10, 20, 30}},
		"trace":    {LogFilter{TraceID: "t1"}, []int64{10}},
		"service":  {LogFilter{Service: "a"}, []int64{10, 30}},
		"severity": {LogFilter{MinSeverity: 13}, []int64{20}},
		"text":     {LogFilter{Text: "Refused"}, []int64{20}},
		"time":     {LogFilter{StartNs: 15, EndNs: 25}, []int64{20}},
	} {
		got, _ := st.QueryLogs(tc.filter)
		var times []int64
		for _, r := range got {
			times = append(times, r.TimestampUnixNano)
		}
		if !reflect.DeepEqual(times, tc.want) {
			t.Errorf("%s: got %v, want %v", name, times, tc.want)
		}
	}

	again := openStore(t, crash(t, dir), config.StorageConfig{})
	if got, _ := again.QueryLogs(LogFilter{}); !reflect.DeepEqual(got, records) {
		t.Errorf("after a restart: %+v", got)
	}
	var buf bytes.Buffer
	if err := again.ExportLogsArrow(&buf, LogFilter{}); err != nil {
		t.Fatal(err)
	}
	reader, err := ipc.NewReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	if !reader.Next() || reader.RecordBatch().NumRows() != 2 {
		t.Error("the Arrow export lacks rows")
	}

	for range compactionFanIn {
		st.AppendLogs(records[:1])
		if _, err := st.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	before := st.Stats()
	st.Maintain(time.Now())
	if after := st.Stats(); after.SegmentCount >= before.SegmentCount || after.LogRowsDisk != before.LogRowsDisk {
		t.Errorf("compaction: %d rows in %d segments, before %d in %d", after.LogRowsDisk, after.SegmentCount, before.LogRowsDisk, before.SegmentCount)
	}
	st.Maintain(time.Now().Add(2 * time.Hour))
	if n := st.Stats().LogRowsDisk; n != 0 {
		t.Errorf("%d rows left after the retention", n)
	}
}
