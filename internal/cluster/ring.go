package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"sync"
)

const defaultReplicas = 64

// NodeInfo describes a node participating in the consistent hash ring.
type NodeInfo struct {
	ID       string `json:"id"`
	HTTPAddr string `json:"http_addr"`
	Healthy  bool   `json:"healthy"`
	IsSelf   bool   `json:"is_self,omitempty"`
}

type ringEntry struct {
	hash uint64
	node NodeInfo
}

// HashRing provides thread-safe consistent-hash routing by trace ID.
type HashRing struct {
	mu       sync.RWMutex
	replicas int
	entries  []ringEntry
	nodes    []NodeInfo
}

// NewHashRing creates a new consistent hash ring with the given virtual node count.
func NewHashRing(replicas int) *HashRing {
	if replicas <= 0 {
		replicas = defaultReplicas
	}
	return &HashRing{
		replicas: replicas,
	}
}

// SetNodes replaces the ring membership with the provided nodes.
// Only healthy nodes are placed onto the active routing ring.
func (r *HashRing) SetNodes(nodes []NodeInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()

	copied := make([]NodeInfo, len(nodes))
	copy(copied, nodes)
	sort.Slice(copied, func(i, j int) bool {
		return copied[i].ID < copied[j].ID
	})
	r.nodes = copied

	entries := make([]ringEntry, 0, len(copied)*r.replicas)
	for _, n := range copied {
		if !n.Healthy {
			continue
		}
		for i := 0; i < r.replicas; i++ {
			key := fmt.Sprintf("%s#%d", n.ID, i)
			entries = append(entries, ringEntry{
				hash: hashKey(key),
				node: n,
			})
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].hash < entries[j].hash
	})
	r.entries = entries
}

// Owner returns the healthy node responsible for the given trace ID.
func (r *HashRing) Owner(traceID string) (NodeInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.entries) == 0 {
		return NodeInfo{}, false
	}
	h := hashKey(traceID)
	idx := sort.Search(len(r.entries), func(i int) bool {
		return r.entries[i].hash >= h
	})
	if idx == len(r.entries) {
		idx = 0
	}
	return r.entries[idx].node, true
}

// Nodes returns a snapshot of all registered nodes (healthy and unhealthy).
func (r *HashRing) Nodes() []NodeInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]NodeInfo, len(r.nodes))
	copy(out, r.nodes)
	return out
}

// TokenDistribution returns the count of virtual nodes owned by each healthy node ID.
func (r *HashRing) TokenDistribution() map[string]int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	dist := make(map[string]int)
	for _, e := range r.entries {
		dist[e.node.ID]++
	}
	return dist
}

func hashKey(s string) uint64 {
	sum := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}
