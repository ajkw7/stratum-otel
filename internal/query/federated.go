package query

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/model"
)

// FederatedEngine fans out read queries across local storage and healthy cluster peers.
type FederatedEngine struct {
	local      *Engine
	clusterMgr *cluster.Manager
	httpClient *http.Client
}

// NewFederatedEngine creates a FederatedEngine wrapping a local Engine and cluster Manager.
func NewFederatedEngine(local *Engine, clusterMgr *cluster.Manager) *FederatedEngine {
	return &FederatedEngine{
		local:      local,
		clusterMgr: clusterMgr,
		httpClient: clusterMgr.PeerClient(3 * time.Second),
	}
}

// TraceSearchResult wraps federated trace summary results and participating node IDs.
type TraceSearchResult struct {
	Traces       []model.TraceSummary `json:"traces"`
	NodesQueried []string             `json:"nodes_queried"`
}

// QueryTraces searches local storage and optionally fans out to healthy remote peers.
func (f *FederatedEngine) QueryTraces(ctx context.Context, filter TraceFilter, rawQuery url.Values, localOnly bool) (*TraceSearchResult, error) {
	localTraces, err := f.local.QueryTraces(filter)
	if err != nil {
		return nil, err
	}
	nodesQueried := []string{f.clusterMgr.Self().ID}
	merged := make(map[string]model.TraceSummary, len(localTraces))
	for _, tr := range localTraces {
		merged[tr.TraceID] = tr
	}

	if !localOnly {
		peers := f.clusterMgr.HealthyRemotePeers()
		if len(peers) > 0 {
			type peerRes struct {
				nodeID string
				traces []model.TraceSummary
			}
			results := make([]peerRes, len(peers))
			var wg sync.WaitGroup
			for i, peer := range peers {
				wg.Add(1)
				go func(idx int, p cluster.NodeInfo) {
					defer wg.Done()
					q := cloneQuery(rawQuery)
					q.Set("local_only", "true")
					var resp TraceSearchResult
					if err := f.getJSON(ctx, p.HTTPAddr+"/api/v1/traces?"+q.Encode(), &resp); err == nil {
						results[idx] = peerRes{nodeID: p.ID, traces: resp.Traces}
					}
				}(i, peer)
			}
			wg.Wait()

			for _, r := range results {
				if r.nodeID == "" {
					continue
				}
				nodesQueried = append(nodesQueried, r.nodeID)
				for _, tr := range r.traces {
					existing, ok := merged[tr.TraceID]
					if !ok || tr.SpanCount > existing.SpanCount {
						merged[tr.TraceID] = tr
					}
				}
			}
		}
	}

	out := make([]model.TraceSummary, 0, len(merged))
	for _, tr := range merged {
		out = append(out, tr)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].StartTimeUnixNano > out[j].StartTimeUnixNano
	})
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return &TraceSearchResult{
		Traces:       out,
		NodesQueried: nodesQueried,
	}, nil
}

// GetTrace retrieves the complete span waterfall for traceID across the cluster.
func (f *FederatedEngine) GetTrace(ctx context.Context, traceID string, localOnly bool) (*TraceDetail, error) {
	localDetail, err := f.local.GetTrace(traceID)
	if err != nil {
		return nil, err
	}
	nodesQueried := []string{f.clusterMgr.Self().ID}
	spanMap := make(map[string]model.Span)
	if localDetail != nil {
		for _, ws := range localDetail.Spans {
			spanMap[ws.Span.SpanID] = ws.Span
		}
	}

	if !localOnly {
		peers := f.clusterMgr.HealthyRemotePeers()
		if len(peers) > 0 {
			type peerRes struct {
				nodeID string
				detail *TraceDetail
			}
			results := make([]peerRes, len(peers))
			var wg sync.WaitGroup
			for i, peer := range peers {
				wg.Add(1)
				go func(idx int, p cluster.NodeInfo) {
					defer wg.Done()
					var detail TraceDetail
					u := p.HTTPAddr + "/api/v1/traces/" + url.PathEscape(traceID) + "?local_only=true"
					if err := f.getJSON(ctx, u, &detail); err == nil && len(detail.Spans) > 0 {
						results[idx] = peerRes{nodeID: p.ID, detail: &detail}
					}
				}(i, peer)
			}
			wg.Wait()

			for _, r := range results {
				if r.nodeID == "" || r.detail == nil {
					continue
				}
				nodesQueried = append(nodesQueried, r.nodeID)
				for _, ws := range r.detail.Spans {
					spanMap[ws.Span.SpanID] = ws.Span
				}
			}
		}
	}

	if len(spanMap) == 0 {
		return nil, nil
	}
	spans := make([]model.Span, 0, len(spanMap))
	for _, sp := range spanMap {
		spans = append(spans, sp)
	}
	return BuildTraceDetail(traceID, spans, nodesQueried), nil
}

// ListMetricNames delegates to the local store catalog (and merges peer names if federated).
func (f *FederatedEngine) ListMetricNames(ctx context.Context, localOnly bool) ([]MetricMetadata, error) {
	local, err := f.local.ListMetricNames()
	if err != nil {
		return nil, err
	}
	if localOnly {
		return local, nil
	}
	peers := f.clusterMgr.HealthyRemotePeers()
	if len(peers) == 0 {
		return local, nil
	}

	merged := make(map[string]MetricMetadata, len(local))
	for _, m := range local {
		merged[m.Name] = m
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, peer := range peers {
		wg.Add(1)
		go func(p cluster.NodeInfo) {
			defer wg.Done()
			var resp struct {
				Metrics []MetricMetadata `json:"metrics"`
			}
			if err := f.getJSON(ctx, p.HTTPAddr+"/api/v1/metrics/names?local_only=true", &resp); err == nil {
				mu.Lock()
				for _, m := range resp.Metrics {
					if known, ok := merged[m.Name]; ok {
						services := slices.Concat(known.Services, m.Services)
						slices.Sort(services)
						known.Services = slices.Compact(services)
						m = known
					}
					merged[m.Name] = m
				}
				mu.Unlock()
			}
		}(peer)
	}
	wg.Wait()

	out := make([]MetricMetadata, 0, len(merged))
	for _, m := range merged {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// QueryMetrics runs a metric query locally and merges peer series when federated.
func (f *FederatedEngine) QueryMetrics(ctx context.Context, q MetricQuery, rawQuery url.Values, localOnly bool) (*MetricQueryResult, error) {
	if localOnly {
		return f.local.QueryMetrics(q)
	}
	peers := f.clusterMgr.HealthyRemotePeers()
	q.Partials = len(peers) > 0
	res, err := f.local.QueryMetrics(q)
	if err != nil || len(peers) == 0 {
		return res, err
	}

	seriesMap := make(map[string]map[int64][]TimeSeriesPoint)
	addSeries := func(series []MetricSeries) {
		for _, s := range series {
			if seriesMap[s.Label] == nil {
				seriesMap[s.Label] = make(map[int64][]TimeSeriesPoint)
			}
			for _, pt := range s.Points {
				seriesMap[s.Label][pt.TimestampNs] = append(seriesMap[s.Label][pt.TimestampNs], pt)
			}
		}
	}
	addSeries(res.Series)

	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, peer := range peers {
		wg.Add(1)
		go func(p cluster.NodeInfo) {
			defer wg.Done()
			qp := cloneQuery(rawQuery)
			qp.Set("local_only", "true")
			qp.Set("partials", "true")
			var pr MetricQueryResult
			if err := f.getJSON(ctx, p.HTTPAddr+"/api/v1/metrics/query?"+qp.Encode(), &pr); err == nil {
				if needsPartials(res.Aggregation) {
					f.fillMissingPartials(ctx, p, qp, pr.Series)
				}
				mu.Lock()
				res.NodesQueried = append(res.NodesQueried, p.ID)
				if res.Unit == "" && pr.Unit != "" {
					res.Unit = pr.Unit
				}
				addSeries(pr.Series)
				mu.Unlock()
			}
		}(peer)
	}
	wg.Wait()

	labels := make([]string, 0, len(seriesMap))
	for l := range seriesMap {
		labels = append(labels, l)
	}
	sort.Strings(labels)

	mergedSeries := make([]MetricSeries, 0, len(labels))
	for _, l := range labels {
		tsList := make([]int64, 0, len(seriesMap[l]))
		for ts := range seriesMap[l] {
			tsList = append(tsList, ts)
		}
		sort.Slice(tsList, func(i, j int) bool { return tsList[i] < tsList[j] })
		pts := make([]TimeSeriesPoint, 0, len(tsList))
		for _, ts := range tsList {
			if v := mergePoints(seriesMap[l][ts], res.Aggregation); isFinite(v) {
				pts = append(pts, TimeSeriesPoint{TimestampNs: ts, Value: v})
			}
		}
		mergedSeries = append(mergedSeries, MetricSeries{Label: l, Points: pts})
	}
	res.Series = mergedSeries
	return res, nil
}

// fillMissingPartials handles peers that predate partial results. Their counts come from a second
// query, so averages stay exact. For p95 the peer's own p95 stands for all its values, which is
// only an approximation.
func (f *FederatedEngine) fillMissingPartials(ctx context.Context, p cluster.NodeInfo, qp url.Values, series []MetricSeries) {
	missing := false
	for _, s := range series {
		for _, pt := range s.Points {
			missing = missing || pt.Count == 0
		}
	}
	if !missing {
		return
	}
	type key struct {
		label string
		ts    int64
	}
	counts := make(map[key]uint64)
	qp.Set("agg", "count")
	var cr MetricQueryResult
	if err := f.getJSON(ctx, p.HTTPAddr+"/api/v1/metrics/query?"+qp.Encode(), &cr); err == nil {
		for _, s := range cr.Series {
			for _, pt := range s.Points {
				counts[key{s.Label, pt.TimestampNs}] = uint64(pt.Value)
			}
		}
	}
	for _, s := range series {
		for i := range s.Points {
			pt := &s.Points[i]
			if pt.Count > 0 {
				continue
			}
			pt.Count = max(counts[key{s.Label, pt.TimestampNs}], 1)
			pt.Sum = pt.Value * float64(pt.Count)
			pt.Samples = []float64{pt.Value}
		}
	}
}

// ServiceOverview returns RED metrics and dependency edges across the cluster.
func (f *FederatedEngine) ServiceOverview(ctx context.Context, startNs, endNs int64, rawQuery url.Values, localOnly bool) (*ServiceOverviewResult, error) {
	res, err := f.local.ServiceOverview(startNs, endNs)
	if err != nil {
		return nil, err
	}
	if localOnly {
		return res, nil
	}
	peers := f.clusterMgr.HealthyRemotePeers()
	if len(peers) == 0 {
		return res, nil
	}

	svcMap := make(map[string]model.ServiceStats, len(res.Services))
	for _, s := range res.Services {
		svcMap[s.ServiceName] = s
	}
	edgeMap := make(map[string]model.ServiceEdge, len(res.Edges))
	for _, e := range res.Edges {
		edgeMap[e.Source+"->"+e.Target] = e
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, peer := range peers {
		wg.Add(1)
		go func(p cluster.NodeInfo) {
			defer wg.Done()
			qp := cloneQuery(rawQuery)
			qp.Set("local_only", "true")
			var pr ServiceOverviewResult
			if err := f.getJSON(ctx, p.HTTPAddr+"/api/v1/services?"+qp.Encode(), &pr); err == nil {
				mu.Lock()
				res.NodesQueried = append(res.NodesQueried, p.ID)
				for _, s := range pr.Services {
					cur, ok := svcMap[s.ServiceName]
					if !ok {
						svcMap[s.ServiceName] = s
						continue
					}
					total := cur.RequestCount + s.RequestCount
					errs := cur.ErrorCount + s.ErrorCount
					wAvg := 0.0
					errRate := 0.0
					if total > 0 {
						wAvg = (cur.AvgMs*float64(cur.RequestCount) + s.AvgMs*float64(s.RequestCount)) / float64(total)
						errRate = float64(errs) / float64(total)
					}
					svcMap[s.ServiceName] = model.ServiceStats{
						ServiceName:  s.ServiceName,
						RequestCount: total,
						ErrorCount:   errs,
						ErrorRate:    errRate,
						AvgMs:        wAvg,
						P50Ms:        maxFloat(cur.P50Ms, s.P50Ms),
						P95Ms:        maxFloat(cur.P95Ms, s.P95Ms),
						P99Ms:        maxFloat(cur.P99Ms, s.P99Ms),
					}
				}
				for _, e := range pr.Edges {
					k := e.Source + "->" + e.Target
					cur, ok := edgeMap[k]
					if !ok {
						edgeMap[k] = e
						continue
					}
					calls := cur.CallCount + e.CallCount
					errs := cur.ErrorCount + e.ErrorCount
					wAvg := 0.0
					errRate := 0.0
					if calls > 0 {
						wAvg = (cur.AvgMs*float64(cur.CallCount) + e.AvgMs*float64(e.CallCount)) / float64(calls)
						errRate = float64(errs) / float64(calls)
					}
					edgeMap[k] = model.ServiceEdge{
						Source:     e.Source,
						Target:     e.Target,
						CallCount:  calls,
						ErrorCount: errs,
						ErrorRate:  errRate,
						AvgMs:      wAvg,
					}
				}
				mu.Unlock()
			}
		}(peer)
	}
	wg.Wait()

	svcs := make([]model.ServiceStats, 0, len(svcMap))
	for _, s := range svcMap {
		svcs = append(svcs, s)
	}
	sort.Slice(svcs, func(i, j int) bool { return svcs[i].RequestCount > svcs[j].RequestCount })

	edges := make([]model.ServiceEdge, 0, len(edgeMap))
	for _, e := range edgeMap {
		edges = append(edges, e)
	}
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].Source != edges[j].Source {
			return edges[i].Source < edges[j].Source
		}
		return edges[i].Target < edges[j].Target
	})
	res.Services = svcs
	res.Edges = edges
	return res, nil
}

func (f *FederatedEngine) getJSON(ctx context.Context, rawURL string, dst any) error {
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	resp, err := f.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return http.ErrNoLocation
	}
	return json.NewDecoder(resp.Body).Decode(dst)
}

func cloneQuery(src url.Values) url.Values {
	dst := make(url.Values, len(src))
	for k, v := range src {
		cp := make([]string, len(v))
		copy(cp, v)
		dst[k] = cp
	}
	return dst
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
