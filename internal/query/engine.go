package query

import (
	"math"
	"sort"
	"strings"

	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/storage"
)

// TraceFilter defines search criteria for trace summaries.
type TraceFilter struct {
	TraceID       string
	Service       string
	SpanName      string
	Status        string
	MinDurationMs float64
	MaxDurationMs float64
	AttrKey       string
	AttrValue     string
	StartNs       int64
	EndNs         int64
	Limit         int
}

// WaterfallSpan pairs a Span with its computed tree depth for UI rendering.
type WaterfallSpan struct {
	Span  model.Span `json:"span"`
	Depth int        `json:"depth"`
}

// TraceDetail holds the full span waterfall for a single trace ID.
type TraceDetail struct {
	TraceID           string          `json:"trace_id"`
	StartTimeUnixNano int64           `json:"start_time_unix_nano"`
	EndTimeUnixNano   int64           `json:"end_time_unix_nano"`
	TotalDurationNs   int64           `json:"total_duration_ns"`
	Services          []string        `json:"services"`
	Spans             []WaterfallSpan `json:"spans"`
	NodesQueried      []string        `json:"nodes_queried,omitempty"`
}

// MetricQuery defines parameters for time-series metric aggregation.
type MetricQuery struct {
	Name        string
	Service     string
	StartNs     int64
	EndNs       int64
	StepSeconds int64
	Aggregation string // avg, sum, min, max, count, p95
	GroupBy     string
	Partials    bool // add what another node needs to merge the points with its own
}

// TimeSeriesPoint is a single bucketed metric point.
type TimeSeriesPoint struct {
	TimestampNs int64   `json:"timestamp_ns"`
	Value       float64 `json:"value"`

	// Set only for MetricQuery.Partials.
	Count   uint64    `json:"count,omitempty"`
	Sum     float64   `json:"sum,omitempty"`
	Samples []float64 `json:"samples,omitempty"` // p95 only: sorted, at most maxPartialSamples
}

// MetricSeries represents one labeled line in a metric query result.
type MetricSeries struct {
	Label  string            `json:"label"`
	Points []TimeSeriesPoint `json:"points"`
}

// MetricQueryResult is the JSON response for metric queries.
type MetricQueryResult struct {
	Name         string         `json:"name"`
	Unit         string         `json:"unit"`
	Aggregation  string         `json:"aggregation"`
	StepSeconds  int64          `json:"step_seconds"`
	Series       []MetricSeries `json:"series"`
	NodesQueried []string       `json:"nodes_queried,omitempty"`
}

// MetricMetadata describes a discovered metric in storage.
type MetricMetadata struct {
	Name        string   `json:"name"`
	Type        string   `json:"type"`
	Unit        string   `json:"unit"`
	Description string   `json:"description"`
	Services    []string `json:"services"`
}

// ServiceOverviewResult holds RED metrics and dependency edges.
type ServiceOverviewResult struct {
	Services     []model.ServiceStats `json:"services"`
	Edges        []model.ServiceEdge  `json:"edges"`
	NodesQueried []string             `json:"nodes_queried,omitempty"`
}

// Engine executes trace, metric, and service queries against the local Store.
type Engine struct {
	store  *storage.Store
	nodeID string
}

// NewEngine creates a local query Engine backed by store.
func NewEngine(store *storage.Store, nodeID string) *Engine {
	return &Engine{store: store, nodeID: nodeID}
}

// QueryTraces searches spans and returns aggregated trace summaries matching filter.
func (e *Engine) QueryTraces(filter TraceFilter) ([]model.TraceSummary, error) {
	if filter.Limit <= 0 {
		filter.Limit = 100
	}
	spans, err := e.store.QuerySpans(storage.SpanFilter{
		TraceID: filter.TraceID,
		Service: filter.Service,
		StartNs: filter.StartNs,
		EndNs:   filter.EndNs,
	})
	if err != nil {
		return nil, err
	}
	// The service and time predicates select traces. Summaries need every span of those traces.
	if len(spans) > 0 && (filter.Service != "" || filter.StartNs > 0 || filter.EndNs > 0) {
		ids := make(map[string]struct{})
		for _, sp := range spans {
			ids[sp.TraceID] = struct{}{}
		}
		if spans, err = e.store.QuerySpans(storage.SpanFilter{TraceIDs: ids}); err != nil {
			return nil, err
		}
	}

	byTrace := make(map[string][]model.Span)
	for _, sp := range spans {
		byTrace[sp.TraceID] = append(byTrace[sp.TraceID], sp)
	}

	summaries := make([]model.TraceSummary, 0, len(byTrace))
	for traceID, trSpans := range byTrace {
		if !matchesTraceFilter(trSpans, filter) {
			continue
		}
		summaries = append(summaries, buildTraceSummary(traceID, trSpans, e.nodeID))
	}

	sort.Slice(summaries, func(i, j int) bool {
		return summaries[i].StartTimeUnixNano > summaries[j].StartTimeUnixNano
	})
	if len(summaries) > filter.Limit {
		summaries = summaries[:filter.Limit]
	}
	return summaries, nil
}

// GetTrace loads all spans for traceID and computes waterfall depth metadata.
func (e *Engine) GetTrace(traceID string) (*TraceDetail, error) {
	spans, err := e.store.QuerySpans(storage.SpanFilter{TraceID: traceID})
	if err != nil {
		return nil, err
	}
	if len(spans) == 0 {
		return nil, nil
	}
	return BuildTraceDetail(traceID, spans, []string{e.nodeID}), nil
}

// BuildTraceDetail builds a sorted waterfall TraceDetail from raw spans.
func BuildTraceDetail(traceID string, spans []model.Span, nodesQueried []string) *TraceDetail {
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].StartTimeUnixNano != spans[j].StartTimeUnixNano {
			return spans[i].StartTimeUnixNano < spans[j].StartTimeUnixNano
		}
		return spans[i].SpanID < spans[j].SpanID
	})

	spanByID := make(map[string]model.Span, len(spans))
	svcSet := make(map[string]struct{})
	minStart := spans[0].StartTimeUnixNano
	maxEnd := spans[0].EndTimeUnixNano
	for _, sp := range spans {
		spanByID[sp.SpanID] = sp
		svcSet[sp.ServiceName] = struct{}{}
		if sp.StartTimeUnixNano < minStart {
			minStart = sp.StartTimeUnixNano
		}
		if sp.EndTimeUnixNano > maxEnd {
			maxEnd = sp.EndTimeUnixNano
		}
	}

	depthMemo := make(map[string]int, len(spans))
	var getDepth func(id string, seen map[string]bool) int
	getDepth = func(id string, seen map[string]bool) int {
		if d, ok := depthMemo[id]; ok {
			return d
		}
		sp, ok := spanByID[id]
		if !ok || sp.ParentSpanID == "" || sp.ParentSpanID == id || seen[id] {
			depthMemo[id] = 0
			return 0
		}
		if _, exists := spanByID[sp.ParentSpanID]; !exists {
			depthMemo[id] = 0
			return 0
		}
		seen[id] = true
		d := 1 + getDepth(sp.ParentSpanID, seen)
		depthMemo[id] = d
		return d
	}

	wf := make([]WaterfallSpan, 0, len(spans))
	for _, sp := range spans {
		wf = append(wf, WaterfallSpan{
			Span:  sp,
			Depth: getDepth(sp.SpanID, make(map[string]bool)),
		})
	}

	services := make([]string, 0, len(svcSet))
	for s := range svcSet {
		services = append(services, s)
	}
	sort.Strings(services)

	totalDur := maxEnd - minStart
	if totalDur < 0 {
		totalDur = 0
	}
	return &TraceDetail{
		TraceID:           traceID,
		StartTimeUnixNano: minStart,
		EndTimeUnixNano:   maxEnd,
		TotalDurationNs:   totalDur,
		Services:          services,
		Spans:             wf,
		NodesQueried:      nodesQueried,
	}
}

// ListMetricNames returns distinct metric definitions stored locally.
func (e *Engine) ListMetricNames() ([]MetricMetadata, error) {
	points, err := e.store.QueryMetrics(storage.MetricFilter{})
	if err != nil {
		return nil, err
	}
	type entry struct {
		meta MetricMetadata
		svcs map[string]struct{}
	}
	byName := make(map[string]*entry)
	for _, p := range points {
		en, ok := byName[p.Name]
		if !ok {
			en = &entry{
				meta: MetricMetadata{
					Name:        p.Name,
					Type:        p.Type,
					Unit:        p.Unit,
					Description: p.Description,
				},
				svcs: make(map[string]struct{}),
			}
			byName[p.Name] = en
		}
		en.svcs[p.ServiceName] = struct{}{}
	}
	out := make([]MetricMetadata, 0, len(byName))
	for _, en := range byName {
		for s := range en.svcs {
			en.meta.Services = append(en.meta.Services, s)
		}
		sort.Strings(en.meta.Services)
		out = append(out, en.meta)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// QueryMetrics buckets and aggregates stored metric points into time series. Points that are NaN or
// infinite are left out.
func (e *Engine) QueryMetrics(q MetricQuery) (*MetricQueryResult, error) {
	if q.StepSeconds <= 0 {
		q.StepSeconds = 15
	}
	if q.Aggregation == "" {
		q.Aggregation = "avg"
	}
	q.Aggregation = strings.ToLower(q.Aggregation)

	points, err := e.store.QueryMetrics(storage.MetricFilter{
		Name:    q.Name,
		Service: q.Service,
		StartNs: q.StartNs,
		EndNs:   q.EndNs,
	})
	if err != nil {
		return nil, err
	}

	unit := ""
	stepNs := q.StepSeconds * 1e9
	// label -> bucketTs -> []float64
	buckets := make(map[string]map[int64][]float64)

	for _, p := range points {
		if !isFinite(p.Value) {
			continue // JSON has no NaN or infinity
		}
		if unit == "" && p.Unit != "" {
			unit = p.Unit
		}
		label := metricLabel(p, q.GroupBy)
		ts := (p.TimestampUnixNano / stepNs) * stepNs
		if buckets[label] == nil {
			buckets[label] = make(map[int64][]float64)
		}
		buckets[label][ts] = append(buckets[label][ts], p.Value)
	}

	labels := make([]string, 0, len(buckets))
	for l := range buckets {
		labels = append(labels, l)
	}
	sort.Strings(labels)

	series := make([]MetricSeries, 0, len(labels))
	for _, l := range labels {
		bMap := buckets[l]
		tsList := make([]int64, 0, len(bMap))
		for ts := range bMap {
			tsList = append(tsList, ts)
		}
		sort.Slice(tsList, func(i, j int) bool { return tsList[i] < tsList[j] })

		pts := make([]TimeSeriesPoint, 0, len(tsList))
		for _, ts := range tsList {
			pt := TimeSeriesPoint{
				TimestampNs: ts,
				Value:       aggregate(bMap[ts], q.Aggregation),
			}
			if q.Partials {
				addPartials(&pt, bMap[ts], q.Aggregation)
			}
			if isFinite(pt.Value) && isFinite(pt.Sum) { // sums can overflow
				pts = append(pts, pt)
			}
		}
		series = append(series, MetricSeries{Label: l, Points: pts})
	}

	return &MetricQueryResult{
		Name:         q.Name,
		Unit:         unit,
		Aggregation:  q.Aggregation,
		StepSeconds:  q.StepSeconds,
		Series:       series,
		NodesQueried: []string{e.nodeID},
	}, nil
}

// ServiceOverview computes per-service RED metrics and caller->callee dependency edges.
func (e *Engine) ServiceOverview(startNs, endNs int64) (*ServiceOverviewResult, error) {
	spans, err := e.store.QuerySpans(storage.SpanFilter{
		StartNs: startNs,
		EndNs:   endNs,
	})
	if err != nil {
		return nil, err
	}
	res := BuildServiceOverview(spans)
	res.NodesQueried = []string{e.nodeID}
	return res, nil
}

// BuildServiceOverview aggregates RED stats and cross-service edges from raw spans.
func BuildServiceOverview(spans []model.Span) *ServiceOverviewResult {
	type svcAcc struct {
		reqs    int64
		errs    int64
		dursMs  []float64
		sumDurM float64
	}
	type edgeAcc struct {
		source string
		target string
		calls  int64
		errs   int64
		sumMs  float64
	}

	byID := make(map[string]model.Span, len(spans))
	acc := make(map[string]*svcAcc)

	for _, sp := range spans {
		byID[sp.SpanID] = sp
		a := acc[sp.ServiceName]
		if a == nil {
			a = &svcAcc{}
			acc[sp.ServiceName] = a
		}
		a.reqs++
		if strings.EqualFold(sp.StatusCode, "ERROR") {
			a.errs++
		}
		durMs := float64(sp.DurationNs) / 1e6
		a.dursMs = append(a.dursMs, durMs)
		a.sumDurM += durMs
	}

	edgeMap := make(map[string]*edgeAcc)
	for _, sp := range spans {
		if sp.ParentSpanID == "" {
			continue
		}
		parent, ok := byID[sp.ParentSpanID]
		if !ok || parent.ServiceName == sp.ServiceName {
			continue
		}
		key := parent.ServiceName + "->" + sp.ServiceName
		ea := edgeMap[key]
		if ea == nil {
			ea = &edgeAcc{source: parent.ServiceName, target: sp.ServiceName}
			edgeMap[key] = ea
		}
		ea.calls++
		if strings.EqualFold(sp.StatusCode, "ERROR") {
			ea.errs++
		}
		ea.sumMs += float64(sp.DurationNs) / 1e6
	}

	services := make([]model.ServiceStats, 0, len(acc))
	for name, a := range acc {
		sort.Float64s(a.dursMs)
		errRate := 0.0
		if a.reqs > 0 {
			errRate = float64(a.errs) / float64(a.reqs)
		}
		avgMs := 0.0
		if a.reqs > 0 {
			avgMs = a.sumDurM / float64(a.reqs)
		}
		services = append(services, model.ServiceStats{
			ServiceName:  name,
			RequestCount: a.reqs,
			ErrorCount:   a.errs,
			ErrorRate:    errRate,
			AvgMs:        avgMs,
			P50Ms:        percentile(a.dursMs, 50),
			P95Ms:        percentile(a.dursMs, 95),
			P99Ms:        percentile(a.dursMs, 99),
		})
	}
	sort.Slice(services, func(i, j int) bool {
		return services[i].RequestCount > services[j].RequestCount
	})

	edges := make([]model.ServiceEdge, 0, len(edgeMap))
	for _, ea := range edgeMap {
		errRate := 0.0
		avgMs := 0.0
		if ea.calls > 0 {
			errRate = float64(ea.errs) / float64(ea.calls)
			avgMs = ea.sumMs / float64(ea.calls)
		}
		edges = append(edges, model.ServiceEdge{
			Source:     ea.source,
			Target:     ea.target,
			CallCount:  ea.calls,
			ErrorCount: ea.errs,
			ErrorRate:  errRate,
			AvgMs:      avgMs,
		})
	}
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].Source != edges[j].Source {
			return edges[i].Source < edges[j].Source
		}
		return edges[i].Target < edges[j].Target
	})

	return &ServiceOverviewResult{
		Services: services,
		Edges:    edges,
	}
}

func matchesTraceFilter(spans []model.Span, f TraceFilter) bool {
	if len(spans) == 0 {
		return false
	}
	minStart := spans[0].StartTimeUnixNano
	maxEnd := spans[0].EndTimeUnixNano
	hasErr := false
	svcMatch := f.Service == ""
	opMatch := f.SpanName == ""
	attrMatch := f.AttrKey == ""

	opLower := strings.ToLower(f.SpanName)
	for _, sp := range spans {
		if sp.StartTimeUnixNano < minStart {
			minStart = sp.StartTimeUnixNano
		}
		if sp.EndTimeUnixNano > maxEnd {
			maxEnd = sp.EndTimeUnixNano
		}
		if strings.EqualFold(sp.StatusCode, "ERROR") {
			hasErr = true
		}
		if !svcMatch && sp.ServiceName == f.Service {
			svcMatch = true
		}
		// With a service filter, the name and attribute must match a span of that service.
		if f.Service != "" && sp.ServiceName != f.Service {
			continue
		}
		if !opMatch && strings.Contains(strings.ToLower(sp.Name), opLower) {
			opMatch = true
		}
		if !attrMatch {
			if v, ok := sp.SpanAttrs[f.AttrKey]; ok && (f.AttrValue == "" || v == f.AttrValue) {
				attrMatch = true
			} else if v, ok := sp.ResourceAttrs[f.AttrKey]; ok && (f.AttrValue == "" || v == f.AttrValue) {
				attrMatch = true
			}
		}
	}
	if !svcMatch || !opMatch || !attrMatch {
		return false
	}
	if f.Status == "ERROR" && !hasErr {
		return false
	}
	if f.Status == "OK" && hasErr {
		return false
	}
	durMs := float64(maxEnd-minStart) / 1e6
	if f.MinDurationMs > 0 && durMs < f.MinDurationMs {
		return false
	}
	if f.MaxDurationMs > 0 && durMs > f.MaxDurationMs {
		return false
	}
	return true
}

func buildTraceSummary(traceID string, spans []model.Span, nodeID string) model.TraceSummary {
	sort.Slice(spans, func(i, j int) bool {
		return spans[i].StartTimeUnixNano < spans[j].StartTimeUnixNano
	})
	root := spans[0]
	for _, sp := range spans {
		if sp.ParentSpanID == "" {
			root = sp
			break
		}
	}
	svcSet := make(map[string]struct{})
	minStart := spans[0].StartTimeUnixNano
	maxEnd := spans[0].EndTimeUnixNano
	errCount := 0
	policy := ""
	for _, sp := range spans {
		svcSet[sp.ServiceName] = struct{}{}
		if sp.StartTimeUnixNano < minStart {
			minStart = sp.StartTimeUnixNano
		}
		if sp.EndTimeUnixNano > maxEnd {
			maxEnd = sp.EndTimeUnixNano
		}
		if strings.EqualFold(sp.StatusCode, "ERROR") {
			errCount++
		}
		if policy == "" && sp.SamplingPolicy != "" {
			policy = sp.SamplingPolicy
		}
	}
	services := make([]string, 0, len(svcSet))
	for s := range svcSet {
		services = append(services, s)
	}
	sort.Strings(services)

	dur := maxEnd - minStart
	if dur < 0 {
		dur = 0
	}
	return model.TraceSummary{
		TraceID:           traceID,
		RootService:       root.ServiceName,
		RootSpanName:      root.Name,
		Services:          services,
		SpanCount:         len(spans),
		ErrorCount:        errCount,
		StartTimeUnixNano: minStart,
		DurationNs:        dur,
		HasError:          errCount > 0,
		SamplingPolicy:    policy,
		NodeID:            nodeID,
	}
}

func metricLabel(p model.MetricPoint, groupBy string) string {
	switch groupBy {
	case "", "service_name", "service":
		return p.ServiceName
	default:
		if v, ok := p.Attributes[groupBy]; ok && v != "" {
			return groupBy + "=" + v
		}
		if v, ok := p.ResourceAttrs[groupBy]; ok && v != "" {
			return groupBy + "=" + v
		}
		return p.ServiceName
	}
}

func aggregate(vals []float64, agg string) float64 {
	if len(vals) == 0 {
		return 0
	}
	switch agg {
	case "count":
		return float64(len(vals))
	case "sum":
		s := 0.0
		for _, v := range vals {
			s += v
		}
		return s
	case "min":
		m := vals[0]
		for _, v := range vals[1:] {
			if v < m {
				m = v
			}
		}
		return m
	case "max":
		m := vals[0]
		for _, v := range vals[1:] {
			if v > m {
				m = v
			}
		}
		return m
	case "p95":
		cp := make([]float64, len(vals))
		copy(cp, vals)
		sort.Float64s(cp)
		return percentile(cp, 95)
	default: // avg
		s := 0.0
		for _, v := range vals {
			s += v
		}
		return s / float64(len(vals))
	}
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func percentile(sorted []float64, pct float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	idx := (pct / 100.0) * float64(len(sorted)-1)
	lo := int(math.Floor(idx))
	hi := int(math.Ceil(idx))
	if lo == hi {
		return sorted[lo]
	}
	frac := idx - float64(lo)
	return sorted[lo]*(1-frac) + sorted[hi]*frac
}
