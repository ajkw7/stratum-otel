package model

import "unsafe"

// attrOverhead approximates what a map entry takes besides the text: two string headers and the
// map's own bookkeeping.
const attrOverhead = 48

// ApproxBytes estimates the memory s holds. SamplingPolicy is left out, so that the estimate does
// not change when the sampler sets it.
func (s Span) ApproxBytes() int64 {
	n := int(unsafe.Sizeof(s)) + len(s.TraceID) + len(s.SpanID) + len(s.ParentSpanID) +
		len(s.ServiceName) + len(s.Name) + len(s.StatusMessage) +
		attrBytes(s.ResourceAttrs) + attrBytes(s.SpanAttrs)
	for _, ev := range s.Events {
		n += int(unsafe.Sizeof(ev)) + len(ev.Name) + attrBytes(ev.Attributes)
	}
	for _, link := range s.Links {
		n += int(unsafe.Sizeof(link)) + len(link.TraceID) + len(link.SpanID) + len(link.TraceState) + attrBytes(link.Attributes)
	}
	return int64(n)
}

// ApproxBytes estimates the memory p holds.
func (p MetricPoint) ApproxBytes() int64 {
	n := int(unsafe.Sizeof(p)) + len(p.ServiceName) + len(p.Name) + len(p.Description) + len(p.Unit) +
		len(p.Buckets)*int(unsafe.Sizeof(HistogramBucket{})) +
		attrBytes(p.ResourceAttrs) + attrBytes(p.Attributes)
	if h := p.ExpHistogram; h != nil {
		n += int(unsafe.Sizeof(*h)) + 8*(len(h.Positive.Counts)+len(h.Negative.Counts))
	}
	return int64(n)
}

// ApproxBytes estimates the memory r holds.
func (r LogRecord) ApproxBytes() int64 {
	n := int(unsafe.Sizeof(r)) + len(r.ServiceName) + len(r.SeverityText) + len(r.Body) + len(r.EventName) +
		len(r.TraceID) + len(r.SpanID) + attrBytes(r.ResourceAttrs) + attrBytes(r.Attributes)
	return int64(n)
}

// ApproxBytes estimates the memory p holds.
func (p ProfileSample) ApproxBytes() int64 {
	n := int(unsafe.Sizeof(p)) + len(p.ServiceName) + len(p.ProfileType) + len(p.Unit) +
		len(p.Stack) + len(p.TraceID) + len(p.SpanID) + len(p.NodeID) + attrBytes(p.Labels)
	return int64(n)
}

// ApproxBytes sums the estimates of rows.
func ApproxBytes[T interface{ ApproxBytes() int64 }](rows []T) int64 {
	var n int64
	for _, row := range rows {
		n += row.ApproxBytes()
	}
	return n
}

func attrBytes(attrs map[string]string) int {
	n := len(attrs) * attrOverhead
	for k, v := range attrs {
		n += len(k) + len(v)
	}
	return n
}
