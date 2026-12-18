package model

// SpanEvent represents a timestamped event attached to a span.
type SpanEvent struct {
	TimeUnixNano int64             `json:"time_unix_nano"`
	Name         string            `json:"name"`
	Attributes   map[string]string `json:"attributes,omitempty"`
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
	NodeID            string            `json:"node_id,omitempty"`
}

// HistogramBucket represents a single bucket boundary and count for histogram metrics.
type HistogramBucket struct {
	UpperBound float64 `json:"upper_bound"`
	Count      uint64  `json:"count"`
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
	ResourceAttrs     map[string]string `json:"resource_attrs,omitempty"`
	Attributes        map[string]string `json:"attributes,omitempty"`
	NodeID            string            `json:"node_id,omitempty"`
}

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
