package storage

import (
	"io"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/stratum-otel/collector/internal/model"
)

// ProfileFilter specifies pushdown predicates for querying profile samples.
type ProfileFilter struct {
	Service     string
	ProfileType string
	Unit        string
	TraceID     string
	Text        string // contained in stack, ignoring case
	StartNs     int64
	EndNs       int64
}

var profileTable = table[model.ProfileSample]{
	kind: "profiles", rowName: "profile", build: BuildProfilesRecord, read: ReadParquetProfiles, describe: describeProfiles,
}

// ProfileSeries identifies the profile samples of one service that measure the same thing.
type ProfileSeries struct{ ProfileType, Unit, Service string }

// profileRows counts the rows of each series.
type profileRows map[ProfileSeries]int64

func (r profileRows) add(p model.ProfileSample) {
	r[ProfileSeries{ProfileType: p.ProfileType, Unit: p.Unit, Service: p.ServiceName}]++
}

func describeProfiles(samples []model.ProfileSample) *segment {
	var times timeSpan
	series := make(profileRows)
	services, traces := make(map[string]struct{}), make(map[string]struct{})
	for i, p := range samples {
		times.add(i == 0, p.TimestampUnixNano, p.TimestampUnixNano)
		services[p.ServiceName] = struct{}{}
		series.add(p)
		if p.TraceID != "" {
			traces[p.TraceID] = struct{}{}
		}
	}
	return &segment{
		SegmentMeta: SegmentMeta{MinTimeNs: times.min, MaxTimeNs: times.max, Services: sortedKeys(services)},
		traces:      newTraceFilter(traces),
		profiles:    series,
	}
}

// AppendProfiles adds profile samples to the hot buffer and triggers a flush if MaxBatchRows is reached.
func (s *Store) AppendProfiles(samples []model.ProfileSample) {
	s.profiles.append(samples)
}

// QueryProfiles merges matching profile samples from persisted Parquet segments and the hot buffer.
func (s *Store) QueryProfiles(filter ProfileFilter) ([]model.ProfileSample, error) {
	q := segmentQuery{startNs: filter.StartNs, endNs: filter.EndNs, service: filter.Service, traceID: filter.TraceID}
	filter.Text = strings.ToLower(filter.Text)
	return s.profiles.query(q, func(p model.ProfileSample) bool { return matchProfile(p, filter) }), nil
}

// CountProfiles returns the number of profile samples matching filter by series. It reads segments only
// if filter asks for more than a series: the catalog knows how many rows of each they hold.
func (s *Store) CountProfiles(filter ProfileFilter) (map[ProfileSeries]int64, error) {
	out := make(profileRows)
	if filter.TraceID != "" || filter.Text != "" || filter.StartNs > 0 || filter.EndNs > 0 {
		samples, err := s.QueryProfiles(filter)
		for _, p := range samples {
			out.add(p)
		}
		return out, err
	}

	// Under this lock every row is either in a segment or in the buffer.
	s.mu.RLock()
	segs := s.catalog.snapshot(profileTable.kind)
	inMemory := append(slices.Clone(s.profiles.flushing), s.profiles.rows)
	s.mu.RUnlock()
	for _, seg := range segs {
		for series, n := range seg.profiles {
			if matchProfile(model.ProfileSample{ProfileType: series.ProfileType, Unit: series.Unit, ServiceName: series.Service}, filter) {
				out[series] += n
			}
		}
	}
	for _, rows := range inMemory {
		for _, p := range rows {
			if matchProfile(p, filter) {
				out.add(p)
			}
		}
	}
	return out, nil
}

// matchProfile expects f.Text in lower case.
func matchProfile(p model.ProfileSample, f ProfileFilter) bool {
	return (f.Service == "" || p.ServiceName == f.Service) &&
		(f.ProfileType == "" || p.ProfileType == f.ProfileType) &&
		(f.Unit == "" || p.Unit == f.Unit) &&
		(f.TraceID == "" || p.TraceID == f.TraceID) &&
		(f.StartNs <= 0 || p.TimestampUnixNano >= f.StartNs) &&
		(f.EndNs <= 0 || p.TimestampUnixNano <= f.EndNs) &&
		(f.Text == "" || strings.Contains(strings.ToLower(p.Stack), f.Text))
}

// ExportProfilesArrow writes matching profile samples as an Apache Arrow IPC binary stream.
func (s *Store) ExportProfilesArrow(w io.Writer, filter ProfileFilter) error {
	samples, err := s.QueryProfiles(filter)
	if err != nil {
		return err
	}
	var recs []arrow.RecordBatch
	if len(samples) > 0 {
		rec := BuildProfilesRecord(s.alloc, samples)
		defer rec.Release()
		recs = append(recs, rec)
	}
	return WriteArrowIPC(w, ProfilesSchema(), recs)
}

// ProfilesSchema defines the columnar Apache Arrow schema for profile samples.
func ProfilesSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "timestamp_ns", Type: arrow.PrimitiveTypes.Int64},
		{Name: "duration_ns", Type: arrow.PrimitiveTypes.Int64},
		{Name: "service_name", Type: arrow.BinaryTypes.String},
		{Name: "profile_type", Type: arrow.BinaryTypes.String},
		{Name: "unit", Type: arrow.BinaryTypes.String},
		{Name: "stack", Type: arrow.BinaryTypes.String},
		{Name: "value", Type: arrow.PrimitiveTypes.Int64},
		{Name: "count", Type: arrow.PrimitiveTypes.Int64},
		{Name: "trace_id", Type: arrow.BinaryTypes.String},
		{Name: "span_id", Type: arrow.BinaryTypes.String},
		{Name: "labels_json", Type: arrow.BinaryTypes.String},
		{Name: "node_id", Type: arrow.BinaryTypes.String},
	}, nil)
}

// BuildProfilesRecord converts a slice of ProfileSamples into an Arrow RecordBatch.
// Callers must Release() the returned RecordBatch when done.
func BuildProfilesRecord(alloc memory.Allocator, samples []model.ProfileSample) arrow.RecordBatch {
	b := array.NewRecordBuilder(alloc, ProfilesSchema())
	defer b.Release()
	for _, p := range samples {
		for i, value := range []any{
			p.TimestampUnixNano, p.DurationNs, p.ServiceName, p.ProfileType, p.Unit,
			p.Stack, p.Value, p.Count, p.TraceID, p.SpanID, marshalJSONOrEmpty(p.Labels), p.NodeID,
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

// RecordToProfiles decodes an Arrow RecordBatch matching ProfilesSchema into ProfileSamples.
func RecordToProfiles(rec arrow.RecordBatch) []model.ProfileSample {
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
	out := make([]model.ProfileSample, rec.NumRows())
	for i := range out {
		out[i] = model.ProfileSample{
			TimestampUnixNano: num("timestamp_ns", i),
			DurationNs:        num("duration_ns", i),
			ServiceName:       str("service_name", i),
			ProfileType:       str("profile_type", i),
			Unit:              str("unit", i),
			Stack:             str("stack", i),
			Value:             num("value", i),
			Count:             num("count", i),
			TraceID:           str("trace_id", i),
			SpanID:            str("span_id", i),
			NodeID:            str("node_id", i),
		}
		unmarshalJSON(str("labels_json", i), &out[i].Labels)
	}
	return out
}
