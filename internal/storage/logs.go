package storage

import (
	"io"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/stratum-otel/collector/internal/model"
)

// LogFilter specifies pushdown predicates for querying log records.
type LogFilter struct {
	TraceID     string
	Service     string
	MinSeverity int32
	Text        string // contained in the body, ignoring case
	StartNs     int64
	EndNs       int64
}

var logTable = table[model.LogRecord]{
	kind: "logs", rowName: "log", build: BuildLogsRecord, read: ReadParquetLogs, describe: describeLogs,
}

func describeLogs(records []model.LogRecord) *segment {
	var times timeSpan
	services, traces := make(map[string]struct{}), make(map[string]struct{})
	for i, r := range records {
		times.add(i == 0, r.TimestampUnixNano, r.TimestampUnixNano)
		services[r.ServiceName] = struct{}{}
		if r.TraceID != "" {
			traces[r.TraceID] = struct{}{}
		}
	}
	return &segment{
		SegmentMeta: SegmentMeta{MinTimeNs: times.min, MaxTimeNs: times.max, Services: sortedKeys(services)},
		traces:      newTraceFilter(traces),
	}
}

// AppendLogs adds log records to the hot buffer and triggers a flush if MaxBatchRows is reached.
func (s *Store) AppendLogs(records []model.LogRecord) {
	s.logs.append(records)
}

// QueryLogs merges matching log records from persisted Parquet segments and the hot buffer.
func (s *Store) QueryLogs(filter LogFilter) ([]model.LogRecord, error) {
	q := segmentQuery{startNs: filter.StartNs, endNs: filter.EndNs, service: filter.Service, traceID: filter.TraceID}
	filter.Text = strings.ToLower(filter.Text)
	return s.logs.query(q, func(r model.LogRecord) bool { return matchLog(r, filter) }), nil
}

// matchLog expects f.Text in lower case.
func matchLog(r model.LogRecord, f LogFilter) bool {
	return (f.TraceID == "" || r.TraceID == f.TraceID) &&
		(f.Service == "" || r.ServiceName == f.Service) &&
		r.SeverityNumber >= f.MinSeverity &&
		(f.StartNs <= 0 || r.TimestampUnixNano >= f.StartNs) &&
		(f.EndNs <= 0 || r.TimestampUnixNano <= f.EndNs) &&
		(f.Text == "" || strings.Contains(strings.ToLower(r.Body), f.Text))
}

// ExportLogsArrow writes matching log records as an Apache Arrow IPC binary stream.
func (s *Store) ExportLogsArrow(w io.Writer, filter LogFilter) error {
	records, err := s.QueryLogs(filter)
	if err != nil {
		return err
	}
	var recs []arrow.RecordBatch
	if len(records) > 0 {
		rec := BuildLogsRecord(s.alloc, records)
		defer rec.Release()
		recs = append(recs, rec)
	}
	return WriteArrowIPC(w, LogsSchema(), recs)
}

// LogsSchema defines the columnar Apache Arrow schema for OpenTelemetry log records.
func LogsSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "timestamp_ns", Type: arrow.PrimitiveTypes.Int64},
		{Name: "observed_ns", Type: arrow.PrimitiveTypes.Int64},
		{Name: "service_name", Type: arrow.BinaryTypes.String},
		{Name: "severity_number", Type: arrow.PrimitiveTypes.Int64},
		{Name: "severity_text", Type: arrow.BinaryTypes.String},
		{Name: "body", Type: arrow.BinaryTypes.String},
		{Name: "event_name", Type: arrow.BinaryTypes.String},
		{Name: "trace_id", Type: arrow.BinaryTypes.String},
		{Name: "span_id", Type: arrow.BinaryTypes.String},
		{Name: "resource_attrs", Type: arrow.BinaryTypes.String},
		{Name: "attributes", Type: arrow.BinaryTypes.String},
		{Name: "node_id", Type: arrow.BinaryTypes.String},
	}, nil)
}

// BuildLogsRecord converts a slice of LogRecords into an Arrow RecordBatch.
// Callers must Release() the returned RecordBatch when done.
func BuildLogsRecord(alloc memory.Allocator, records []model.LogRecord) arrow.RecordBatch {
	b := array.NewRecordBuilder(alloc, LogsSchema())
	defer b.Release()
	for _, r := range records {
		for i, value := range []any{
			r.TimestampUnixNano, r.ObservedUnixNano, r.ServiceName, int64(r.SeverityNumber), r.SeverityText, r.Body,
			r.EventName, r.TraceID, r.SpanID, marshalJSONOrEmpty(r.ResourceAttrs), marshalJSONOrEmpty(r.Attributes), r.NodeID,
		} {
			switch v := value.(type) {
			case int64:
				b.Field(i).(*array.Int64Builder).Append(v)
			case string:
				b.Field(i).(*array.StringBuilder).Append(v)
			}
		}
	}
	return b.NewRecordBatch()
}

// RecordToLogs decodes an Arrow RecordBatch matching LogsSchema into LogRecords.
func RecordToLogs(rec arrow.RecordBatch) []model.LogRecord {
	columns := columnIndexMap(rec.Schema())
	str := func(name string, row int) string {
		if i, ok := columns[name]; ok {
			if col, ok := rec.Column(i).(*array.String); ok && !col.IsNull(row) {
				return col.Value(row)
			}
		}
		return ""
	}
	num := func(name string, row int) int64 {
		if i, ok := columns[name]; ok {
			if col, ok := rec.Column(i).(*array.Int64); ok && !col.IsNull(row) {
				return col.Value(row)
			}
		}
		return 0
	}
	out := make([]model.LogRecord, rec.NumRows())
	for i := range out {
		out[i] = model.LogRecord{
			TimestampUnixNano: num("timestamp_ns", i),
			ObservedUnixNano:  num("observed_ns", i),
			ServiceName:       str("service_name", i),
			SeverityNumber:    int32(num("severity_number", i)),
			SeverityText:      str("severity_text", i),
			Body:              str("body", i),
			EventName:         str("event_name", i),
			TraceID:           str("trace_id", i),
			SpanID:            str("span_id", i),
			NodeID:            str("node_id", i),
		}
		unmarshalJSON(str("resource_attrs", i), &out[i].ResourceAttrs)
		unmarshalJSON(str("attributes", i), &out[i].Attributes)
	}
	return out
}
