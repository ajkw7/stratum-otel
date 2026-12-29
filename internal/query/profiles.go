package query

import (
	"cmp"
	"context"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/storage"
)

const (
	defaultFlameDepth = 64
	minFlameDepth     = 2 // room for model.TruncatedFrame and the leaf
	maxFlameDepth     = 128
	maxFlameNodes     = 65536 // without the truncated ones, of which each node may have one
	topFunctionsLimit = 50
)

// ProfileTypeMeta summarizes the samples of one profile type and unit across storage.
type ProfileTypeMeta struct {
	ProfileType string   `json:"profile_type"`
	Unit        string   `json:"unit"`
	Services    []string `json:"services"`
	SampleRows  int64    `json:"sample_rows"`
}

// FlameNode is a single node in a flat indexed flamegraph tree arena.
type FlameNode struct {
	ID       int    `json:"id"`
	Name     string `json:"name"`
	Total    int64  `json:"total"`
	Self     int64  `json:"self"`
	Count    int64  `json:"count"`
	Depth    int    `json:"depth"`
	Children []int  `json:"children,omitempty"`
}

// FunctionSummary aggregates Self and cumulative Total values for a function name.
type FunctionSummary struct {
	Name  string `json:"name"`
	Self  int64  `json:"self"`
	Total int64  `json:"total"`
	Count int64  `json:"count"`
}

// FlamegraphResult is the JSON response for flamegraph queries.
type FlamegraphResult struct {
	ProfileType  string            `json:"profile_type"`
	Unit         string            `json:"unit"`
	TotalValue   int64             `json:"total_value"`
	SampleCount  int64             `json:"sample_count"`
	MaxDepth     int               `json:"max_depth"`
	Nodes        []FlameNode       `json:"nodes"`
	TopFunctions []FunctionSummary `json:"top_functions"`
	NodesQueried []string          `json:"nodes_queried"`
}

// profilePair is what a flamegraph shows. Values of different pairs cannot be added up.
type profilePair struct{ profileType, unit string }

// compare orders pairs by preference: CPU time first, then by name. The first pair is the default,
// on every node and in the UI.
func (p profilePair) compare(o profilePair) int {
	rank := func(name, preferred string) int {
		if name == preferred {
			return 0
		}
		return 1
	}
	return cmp.Or(
		cmp.Compare(rank(p.profileType, "cpu"), rank(o.profileType, "cpu")),
		cmp.Compare(p.profileType, o.profileType),
		cmp.Compare(rank(p.unit, "nanoseconds"), rank(o.unit, "nanoseconds")),
		cmp.Compare(p.unit, o.unit),
	)
}

func (m ProfileTypeMeta) pair() profilePair { return profilePair{m.ProfileType, m.Unit} }

// mergeProfileTypes adds up the entries of the same type and unit, and sorts them by preference.
func mergeProfileTypes(lists ...[]ProfileTypeMeta) []ProfileTypeMeta {
	merged := make(map[profilePair]ProfileTypeMeta)
	for _, m := range slices.Concat(lists...) {
		cur := merged[m.pair()]
		m.SampleRows += cur.SampleRows
		m.Services = slices.Concat(cur.Services, m.Services)
		merged[m.pair()] = m
	}
	out := make([]ProfileTypeMeta, 0, len(merged))
	for _, m := range merged {
		slices.Sort(m.Services)
		m.Services = slices.Compact(m.Services)
		if m.Services == nil {
			m.Services = []string{}
		}
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b ProfileTypeMeta) int { return a.pair().compare(b.pair()) })
	return out
}

// ListProfileTypes returns the pairs of profile type and unit in local storage that have samples
// matching filter, the default one first.
func (e *Engine) ListProfileTypes(filter storage.ProfileFilter) ([]ProfileTypeMeta, error) {
	counts, err := e.store.CountProfiles(filter)
	if err != nil {
		return nil, err
	}
	var found []ProfileTypeMeta
	for series, rows := range counts {
		m := ProfileTypeMeta{ProfileType: series.ProfileType, Unit: series.Unit, SampleRows: rows}
		if series.Service != "" {
			m.Services = []string{series.Service}
		}
		found = append(found, m)
	}
	return mergeProfileTypes(found), nil
}

// QueryFlamegraph builds an iterative flamegraph tree from local profile samples matching filter. It
// shows one pair of profile type and unit: the preferred one of those that filter leaves open.
func (e *Engine) QueryFlamegraph(filter storage.ProfileFilter, maxDepth int) (*FlamegraphResult, error) {
	samples, err := e.store.QueryProfiles(filter)
	if err != nil {
		return nil, err
	}
	chosen := profilePair{filter.ProfileType, filter.Unit}
	for i, s := range samples {
		if p := (profilePair{s.ProfileType, s.Unit}); i == 0 || p.compare(chosen) < 0 {
			chosen = p
		}
	}
	arena := newFlameArena(clampFlameDepth(maxDepth))
	for _, s := range samples {
		if s.ProfileType == chosen.profileType && s.Unit == chosen.unit {
			arena.addStack(s.Stack, s.Value, s.Count)
		}
	}
	return arena.finalize(chosen.profileType, chosen.unit, []string{e.nodeID}), nil
}

// ListProfileTypes is Engine.ListProfileTypes for local storage and healthy cluster peers. rawQuery is
// what filter was read from.
func (f *FederatedEngine) ListProfileTypes(ctx context.Context, filter storage.ProfileFilter, rawQuery url.Values, localOnly bool) ([]ProfileTypeMeta, error) {
	local, err := f.local.ListProfileTypes(filter)
	if err != nil || localOnly {
		return local, err
	}
	peers := f.clusterMgr.HealthyRemotePeers()
	q := cloneQuery(rawQuery)
	q.Set("local_only", "true")
	lists := make([][]ProfileTypeMeta, len(peers))
	var wg sync.WaitGroup
	for i, peer := range peers {
		wg.Go(func() {
			var resp struct {
				ProfileTypes []ProfileTypeMeta `json:"profile_types"`
			}
			if err := f.getJSON(ctx, peer.HTTPAddr+"/api/v1/profiles/types?"+q.Encode(), &resp); err == nil {
				lists[i] = resp.ProfileTypes
			}
		})
	}
	wg.Wait()
	return mergeProfileTypes(append(lists, local)...), nil
}

// QueryFlamegraph queries local storage and optionally merges flamegraphs from healthy peers iteratively.
// All nodes are asked for the same pair of profile type and unit. If filter leaves it open, it is the
// preferred one of those that any node has.
func (f *FederatedEngine) QueryFlamegraph(
	ctx context.Context,
	filter storage.ProfileFilter,
	maxDepth int,
	rawQuery url.Values,
	localOnly bool,
) (*FlamegraphResult, error) {
	peers := f.clusterMgr.HealthyRemotePeers()
	if localOnly || len(peers) == 0 {
		return f.local.QueryFlamegraph(filter, maxDepth)
	}
	if filter.ProfileType == "" || filter.Unit == "" {
		types, err := f.ListProfileTypes(ctx, filter, rawQuery, false)
		if err != nil {
			return nil, err
		}
		if len(types) > 0 {
			filter.ProfileType, filter.Unit = types[0].ProfileType, types[0].Unit
		}
	}
	depthCap := clampFlameDepth(maxDepth)
	localRes, err := f.local.QueryFlamegraph(filter, depthCap)
	if err != nil {
		return nil, err
	}

	arena := newFlameArena(depthCap)
	if len(localRes.Nodes) > 0 && localRes.TotalValue > 0 {
		arena.mergeTree(localRes.Nodes)
	}
	nodesQueried := []string{f.clusterMgr.Self().ID}

	type peerResult struct {
		nodeID string
		res    *FlamegraphResult
	}
	results := make([]peerResult, len(peers))
	var wg sync.WaitGroup
	for i, peer := range peers {
		wg.Add(1)
		go func(idx int, p cluster.NodeInfo) {
			defer wg.Done()
			q := cloneQuery(rawQuery)
			q.Set("local_only", "true")
			q.Set("profile_type", filter.ProfileType)
			q.Set("unit", filter.Unit)
			var pr FlamegraphResult
			if err := f.getJSON(ctx, p.HTTPAddr+"/api/v1/profiles/flamegraph?"+q.Encode(), &pr); err == nil {
				results[idx] = peerResult{nodeID: p.ID, res: &pr}
			}
		}(i, peer)
	}
	wg.Wait()

	for _, r := range results {
		if r.nodeID == "" || r.res == nil {
			continue
		}
		nodesQueried = append(nodesQueried, r.nodeID)
		if r.res.TotalValue <= 0 || len(r.res.Nodes) == 0 {
			continue
		}
		if r.res.ProfileType != filter.ProfileType || r.res.Unit != filter.Unit {
			continue
		}
		arena.mergeTree(r.res.Nodes)
	}
	return arena.finalize(filter.ProfileType, filter.Unit, nodesQueried), nil
}

func clampFlameDepth(d int) int {
	if d <= 0 {
		return defaultFlameDepth
	}
	return min(max(d, minFlameDepth), maxFlameDepth)
}

type flameChildKey struct {
	parent int
	name   string
}

type flameArena struct {
	maxDepth int
	nodes    []FlameNode
	children map[flameChildKey]int
}

func newFlameArena(maxDepth int) *flameArena {
	return &flameArena{
		maxDepth: maxDepth,
		nodes:    []FlameNode{{ID: 0, Name: "all", Depth: 0}},
		children: make(map[flameChildKey]int),
	}
}

// getOrAddChild returns the child of parentID called name. If there is no room for it, ok is false and
// id is a node that stands for all that is left out below parentID.
func (a *flameArena) getOrAddChild(parentID int, name string) (id int, ok bool) {
	key := flameChildKey{parent: parentID, name: name}
	if id, ok := a.children[key]; ok {
		return id, true
	}
	if a.nodes[parentID].Depth >= a.maxDepth || len(a.nodes) >= maxFlameNodes {
		if a.nodes[parentID].Name == model.TruncatedFrame {
			return parentID, false
		}
		key.name = model.TruncatedFrame
		if id, ok := a.children[key]; ok {
			return id, false
		}
	}
	id = len(a.nodes)
	a.nodes = append(a.nodes, FlameNode{ID: id, Name: key.name, Depth: a.nodes[parentID].Depth + 1})
	a.nodes[parentID].Children = append(a.nodes[parentID].Children, id)
	a.children[key] = id
	return id, key.name == name
}

func (a *flameArena) addStack(stack string, value, count int64) {
	if value <= 0 {
		return
	}
	if count <= 0 {
		count = 1
	}
	a.nodes[0].Total += value
	a.nodes[0].Count += count

	var frames []string
	for raw := range strings.SplitSeq(stack, ";") {
		if frame := strings.TrimSpace(raw); frame != "" {
			frames = append(frames, frame)
		}
	}
	cur := 0
	for _, frame := range model.TruncateStack(frames, a.maxDepth) {
		next, ok := a.getOrAddChild(cur, frame)
		if next != cur {
			a.nodes[next].Total += value
			a.nodes[next].Count += count
		}
		cur = next
		if !ok {
			break
		}
	}
	a.nodes[cur].Self += value
}

// mergeTree merges a peer's flat flamegraph arena into a iteratively with zero recursion.
func (a *flameArena) mergeTree(peer []FlameNode) {
	if len(peer) == 0 {
		return
	}
	a.nodes[0].Total += peer[0].Total
	a.nodes[0].Self += peer[0].Self
	a.nodes[0].Count += peer[0].Count

	type pair struct{ peerID, dstID int }
	stack := make([]pair, 1, 64)
	stack[0] = pair{peerID: 0, dstID: 0}
	visited := make([]bool, len(peer))
	visited[0] = true

	for steps := 0; len(stack) > 0 && steps < len(peer); steps++ {
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		pNode := peer[top.peerID]

		for _, childPeerID := range pNode.Children {
			if childPeerID <= 0 || childPeerID >= len(peer) || visited[childPeerID] {
				continue
			}
			visited[childPeerID] = true
			cp := peer[childPeerID]
			dstChild, ok := a.getOrAddChild(top.dstID, cp.Name)
			if !ok {
				a.nodes[dstChild].Self += cp.Total
				if dstChild != top.dstID {
					a.nodes[dstChild].Total += cp.Total
					a.nodes[dstChild].Count += cp.Count
				}
				continue
			}
			a.nodes[dstChild].Total += cp.Total
			a.nodes[dstChild].Self += cp.Self
			a.nodes[dstChild].Count += cp.Count
			stack = append(stack, pair{peerID: childPeerID, dstID: dstChild})
		}
	}
}

func (a *flameArena) finalize(profileType, unit string, nodesQueried []string) *FlamegraphResult {
	maxDepth := 0
	for i := range a.nodes {
		if a.nodes[i].Depth > maxDepth {
			maxDepth = a.nodes[i].Depth
		}
		children := a.nodes[i].Children
		sort.Slice(children, func(x, y int) bool {
			nx, ny := a.nodes[children[x]], a.nodes[children[y]]
			if nx.Total != ny.Total {
				return nx.Total > ny.Total
			}
			return nx.Name < ny.Name
		})
	}
	return &FlamegraphResult{
		ProfileType:  profileType,
		Unit:         unit,
		TotalValue:   a.nodes[0].Total,
		SampleCount:  a.nodes[0].Count,
		MaxDepth:     maxDepth,
		Nodes:        a.nodes,
		TopFunctions: computeTopFunctionsIterative(a.nodes),
		NodesQueried: nodesQueried,
	}
}

// computeTopFunctionsIterative computes non-double-counted cumulative Total and Self per function
// using an explicit iterative stack (zero recursion).
func computeTopFunctionsIterative(nodes []FlameNode) []FunctionSummary {
	if len(nodes) <= 1 {
		return []FunctionSummary{}
	}
	stats := make(map[string]*FunctionSummary)
	active := make(map[string]int)

	type frame struct {
		nodeID   int
		childIdx int
	}
	stack := make([]frame, 1, 64)
	stack[0] = frame{nodeID: 0, childIdx: 0}

	limit := len(nodes)*2 + 16
	for steps := 0; len(stack) > 0 && steps < limit; steps++ {
		top := &stack[len(stack)-1]
		cur := nodes[top.nodeID]
		if top.childIdx == 0 && top.nodeID != 0 {
			fs, ok := stats[cur.Name]
			if !ok {
				fs = &FunctionSummary{Name: cur.Name}
				stats[cur.Name] = fs
			}
			fs.Self += cur.Self
			if active[cur.Name] == 0 {
				fs.Total += cur.Total
				fs.Count += cur.Count
			}
			active[cur.Name]++
		}
		if top.childIdx < len(cur.Children) {
			childID := cur.Children[top.childIdx]
			top.childIdx++
			if childID > 0 && childID < len(nodes) {
				stack = append(stack, frame{nodeID: childID, childIdx: 0})
			}
			continue
		}
		if top.nodeID != 0 {
			active[cur.Name]--
		}
		stack = stack[:len(stack)-1]
	}

	out := make([]FunctionSummary, 0, len(stats))
	for _, fs := range stats {
		out = append(out, *fs)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Self != out[j].Self {
			return out[i].Self > out[j].Self
		}
		if out[i].Total != out[j].Total {
			return out[i].Total > out[j].Total
		}
		return out[i].Name < out[j].Name
	})
	if len(out) > topFunctionsLimit {
		out = out[:topFunctionsLimit]
	}
	return out
}
