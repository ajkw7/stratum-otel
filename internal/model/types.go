package model

// SpanEvent represents a timestamped event attached to a span.
type SpanEvent struct {
	TimeUnixNano int64             `json:"time_unix_nano"`
	Name         string            `json:"name"`
	Attributes   map[string]string `json:"attributes,omitempty"`
}

// SpanLink points from a span to another one, usually in a different trace.
type SpanLink struct {
	TraceID    string            `json:"trace_id"`
	SpanID     string            `json:"span_id"`
	TraceState string            `json:"trace_state,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// Span is the canonical representation of an ingested OpenTelemetry span.
type Span struct {
	TraceID           string            `json:"trace_id"`
	SpanID            string            `json:"span_id"`
	ParentSpanID      string            `json:"parent_span_id,omitempty"`
	ServiceName       string            `json:"service_name"`
	Name              string            `json:"name"`
	Kind              string            `json:"kind"`
	StartTimeUnixNano int64             `json:"start_time_unix_nano"`
	EndTimeUnixNano   int64             `json:"end_time_unix_nano"`
	DurationNs        int64             `json:"duration_ns"`
	StatusCode        string            `json:"status_code"`
	StatusMessage     string            `json:"status_message,omitempty"`
	SamplingPolicy    string            `json:"sampling_policy,omitempty"`
	ResourceAttrs     map[string]string `json:"resource_attrs,omitempty"`
	SpanAttrs         map[string]string `json:"span_attrs,omitempty"`
	Events            []SpanEvent       `json:"events,omitempty"`
	Links             []SpanLink        `json:"links,omitempty"`
	NodeID            string            `json:"node_id,omitempty"`

	// WALRow is the row's number in this node's write-ahead log, or zero.
	WALRow uint64 `json:"-"`
}

// LogRow returns s.WALRow.
func (s Span) LogRow() uint64 { return s.WALRow }

// HistogramBucket represents a single bucket boundary and count for histogram metrics.
type HistogramBucket struct {
	UpperBound float64 `json:"upper_bound"`
	Count      uint64  `json:"count"`
}

// ExpBuckets holds one side of an exponential histogram: Counts[i] values had a magnitude above
// base^(Offset+i) and up to base^(Offset+i+1).
type ExpBuckets struct {
	Offset int32    `json:"offset"`
	Counts []uint64 `json:"counts,omitempty"`
}

// ExpHistogram holds the buckets of an exponential histogram as they were received. Their base is
// 2^(2^-Scale).
type ExpHistogram struct {
	Scale         int32      `json:"scale"`
	ZeroCount     uint64     `json:"zero_count,omitempty"`
	ZeroThreshold float64    `json:"zero_threshold,omitempty"`
	Positive      ExpBuckets `json:"positive"`
	Negative      ExpBuckets `json:"negative"`
}

// MetricPoint is the canonical representation of an ingested OpenTelemetry metric data point.
type MetricPoint struct {
	TimestampUnixNano int64             `json:"timestamp_unix_nano"`
	ServiceName       string            `json:"service_name"`
	Name              string            `json:"name"`
	Description       string            `json:"description,omitempty"`
	Unit              string            `json:"unit,omitempty"`
	Type              string            `json:"type"`
	Value             float64           `json:"value"`
	Count             uint64            `json:"count,omitempty"`
	Sum               float64           `json:"sum,omitempty"`
	Buckets           []HistogramBucket `json:"buckets,omitempty"`
	ExpHistogram      *ExpHistogram     `json:"exp_histogram,omitempty"`
	ResourceAttrs     map[string]string `json:"resource_attrs,omitempty"`
	Attributes        map[string]string `json:"attributes,omitempty"`
	NodeID            string            `json:"node_id,omitempty"`

	// WALRow is the row's number in this node's write-ahead log, or zero.
	WALRow uint64 `json:"-"`
}

// LogRow returns p.WALRow.
func (p MetricPoint) LogRow() uint64 { return p.WALRow }

// LogRecord is the canonical representation of an ingested OpenTelemetry log record.
type LogRecord struct {
	TimestampUnixNano int64             `json:"timestamp_unix_nano"` // when observed, if the source gave no time
	ObservedUnixNano  int64             `json:"observed_unix_nano,omitempty"`
	ServiceName       string            `json:"service_name"`
	SeverityNumber    int32             `json:"severity_number"` // 1 to 24, or 0 if unknown
	SeverityText      string            `json:"severity_text,omitempty"`
	Body              string            `json:"body"`
	EventName         string            `json:"event_name,omitempty"`
	TraceID           string            `json:"trace_id,omitempty"`
	SpanID            string            `json:"span_id,omitempty"`
	ResourceAttrs     map[string]string `json:"resource_attrs,omitempty"`
	Attributes        map[string]string `json:"attributes,omitempty"`
	NodeID            string            `json:"node_id,omitempty"`

	// WALRow is the row's number in this node's write-ahead log, or zero.
	WALRow uint64 `json:"-"`
}

// LogRow returns r.WALRow.
func (r LogRecord) LogRow() uint64 { return r.WALRow }

// ProfileSample is the canonical representation of an aggregated profiling stack sample.
type ProfileSample struct {
	TimestampUnixNano int64             `json:"timestamp_unix_nano"`
	DurationNs        int64             `json:"duration_ns,omitempty"`
	ServiceName       string            `json:"service_name"`
	ProfileType       string            `json:"profile_type"` // e.g. "cpu", "samples", "inuse_space", "alloc_objects", "goroutine"
	Unit              string            `json:"unit"`         // e.g. "nanoseconds", "count", "bytes"
	Stack             string            `json:"stack"`        // root-to-leaf ';'-separated function names
	Value             int64             `json:"value"`
	Count             int64             `json:"count"`
	TraceID           string            `json:"trace_id,omitempty"`
	SpanID            string            `json:"span_id,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	NodeID            string            `json:"node_id,omitempty"`
	WALRow            uint64            `json:"-"`
}

// LogRow returns p.WALRow.
func (p ProfileSample) LogRow() uint64 { return p.WALRow }

// TraceSummary aggregates key metadata for a trace in search results.
type TraceSummary struct {
	TraceID           string   `json:"trace_id"`
	RootService       string   `json:"root_service"`
	RootSpanName      string   `json:"root_span_name"`
	Services          []string `json:"services"`
	SpanCount         int      `json:"span_count"`
	ErrorCount        int      `json:"error_count"`
	StartTimeUnixNano int64    `json:"start_time_unix_nano"`
	DurationNs        int64    `json:"duration_ns"`
	HasError          bool     `json:"has_error"`
	SamplingPolicy    string   `json:"sampling_policy,omitempty"`
	NodeID            string   `json:"node_id,omitempty"`
}

// ServiceStats holds RED metrics for a single service.
type ServiceStats struct {
	ServiceName  string  `json:"service_name"`
	RequestCount int64   `json:"request_count"`
	ErrorCount   int64   `json:"error_count"`
	ErrorRate    float64 `json:"error_rate"`
	AvgMs        float64 `json:"avg_ms"`
	P50Ms        float64 `json:"p50_ms"`
	P95Ms        float64 `json:"p95_ms"`
	P99Ms        float64 `json:"p99_ms"`
}

// ServiceEdge represents a caller->callee dependency observed between services.
type ServiceEdge struct {
	Source     string  `json:"source"`
	Target     string  `json:"target"`
	CallCount  int64   `json:"call_count"`
	ErrorCount int64   `json:"error_count"`
	ErrorRate  float64 `json:"error_rate"`
	AvgMs      float64 `json:"avg_ms"`
}
