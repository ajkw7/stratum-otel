package cluster

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stratum-otel/collector/internal/config"
)

// PeerStatus captures live health and routing metadata for a cluster node.
type PeerStatus struct {
	ID       string    `json:"id"`
	HTTPAddr string    `json:"http_addr"`
	Healthy  bool      `json:"healthy"`
	IsSelf   bool      `json:"is_self"`
	LastSeen time.Time `json:"last_seen,omitempty"`
	Tokens   int       `json:"tokens"`
}

// ClusterStatus summarizes cluster membership, hash ring distribution, and routing counters.
type ClusterStatus struct {
	NodeID                 string       `json:"node_id"`
	SelfURL                string       `json:"self_url"`
	HealthyCount           int          `json:"healthy_count"`
	TotalCount             int          `json:"total_count"`
	Nodes                  []PeerStatus `json:"nodes"`
	LocalSpans             uint64       `json:"local_spans"`
	ForwardedSpans         uint64       `json:"forwarded_spans"`
	ForwardErrors          uint64       `json:"forward_errors"`
	ReceivedForwardedSpans uint64       `json:"received_forwarded_spans"`
}

// Manager tracks peer membership, health probing, and the consistent hash ring.
type Manager struct {
	selfNode   NodeInfo
	ring       *HashRing
	httpClient *http.Client

	mu       sync.RWMutex
	peers    map[string]*peerState
	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup

	localSpans             atomic.Uint64
	forwardedSpans         atomic.Uint64
	forwardErrors          atomic.Uint64
	receivedForwardedSpans atomic.Uint64
}

type peerState struct {
	info     NodeInfo
	lastSeen time.Time
}

// NewManager creates a cluster Manager for self and configured peers.
func NewManager(nodeID, selfURL string, peers []config.PeerConfig) *Manager {
	selfURL = strings.TrimRight(strings.TrimSpace(selfURL), "/")
	self := NodeInfo{
		ID:       nodeID,
		HTTPAddr: selfURL,
		Healthy:  true,
		IsSelf:   true,
	}

	peerMap := make(map[string]*peerState)
	now := time.Now()
	for _, p := range peers {
		if p.ID == "" || p.ID == nodeID {
			continue
		}
		addr := strings.TrimRight(strings.TrimSpace(p.HTTPAddr), "/")
		if addr == "" {
			continue
		}
		peerMap[p.ID] = &peerState{
			info: NodeInfo{
				ID:       p.ID,
				HTTPAddr: addr,
				Healthy:  true, // optimistic initial state; health check reconciles quickly
				IsSelf:   false,
			},
			lastSeen: now,
		}
	}

	m := &Manager{
		selfNode: self,
		ring:     NewHashRing(defaultReplicas),
		httpClient: &http.Client{
			Timeout: 2 * time.Second,
		},
		peers:  peerMap,
		stopCh: make(chan struct{}),
	}
	m.rebuildRing()
	return m
}

// Self returns this node's NodeInfo.
func (m *Manager) Self() NodeInfo {
	return m.selfNode
}

// Ring returns the underlying consistent hash ring.
func (m *Manager) Ring() *HashRing {
	return m.ring
}

// Start begins periodic background health checks against peers.
func (m *Manager) Start(interval time.Duration) {
	if interval <= 0 {
		interval = 3 * time.Second
	}
	m.mu.RLock()
	hasPeers := len(m.peers) > 0
	m.mu.RUnlock()
	if !hasPeers {
		return
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.ProbePeers(context.Background())
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-m.stopCh:
				return
			case <-ticker.C:
				m.ProbePeers(context.Background())
			}
		}
	}()
}

// Close stops background peer health probing.
func (m *Manager) Close() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
	})
	m.wg.Wait()
}

// ProbePeers checks GET /internal/v1/health on each peer and updates the hash ring on changes.
func (m *Manager) ProbePeers(ctx context.Context) {
	m.mu.RLock()
	snapshot := make([]NodeInfo, 0, len(m.peers))
	for _, ps := range m.peers {
		snapshot = append(snapshot, ps.info)
	}
	m.mu.RUnlock()

	if len(snapshot) == 0 {
		return
	}

	type probeResult struct {
		id      string
		healthy bool
		seen    time.Time
	}
	results := make([]probeResult, len(snapshot))
	var wg sync.WaitGroup
	for i, peer := range snapshot {
		wg.Add(1)
		go func(idx int, p NodeInfo) {
			defer wg.Done()
			reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, p.HTTPAddr+"/internal/v1/health", nil)
			if err != nil {
				results[idx] = probeResult{id: p.ID, healthy: false}
				return
			}
			resp, err := m.httpClient.Do(req)
			if err != nil {
				results[idx] = probeResult{id: p.ID, healthy: false}
				return
			}
			_ = resp.Body.Close()
			ok := resp.StatusCode >= 200 && resp.StatusCode < 300
			results[idx] = probeResult{id: p.ID, healthy: ok, seen: time.Now()}
		}(i, peer)
	}
	wg.Wait()

	changed := false
	m.mu.Lock()
	for _, res := range results {
		ps, ok := m.peers[res.id]
		if !ok {
			continue
		}
		if ps.info.Healthy != res.healthy {
			ps.info.Healthy = res.healthy
			changed = true
		}
		if res.healthy {
			ps.lastSeen = res.seen
		}
	}
	m.mu.Unlock()

	if changed {
		m.rebuildRing()
	}
}

// HealthyRemotePeers returns all currently healthy peer nodes excluding self.
func (m *Manager) HealthyRemotePeers() []NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]NodeInfo, 0, len(m.peers))
	for _, ps := range m.peers {
		if ps.info.Healthy {
			out = append(out, ps.info)
		}
	}
	return out
}

// RecordReceivedForwarded increments the counter for spans received via peer forwarding.
func (m *Manager) RecordReceivedForwarded(n uint64) {
	m.receivedForwardedSpans.Add(n)
}

// RecordLocalSpans increments the counter for spans routed to the local sampler.
func (m *Manager) RecordLocalSpans(n uint64) {
	m.localSpans.Add(n)
}

// RecordForwardedSpans increments the counter for spans forwarded to remote peers.
func (m *Manager) RecordForwardedSpans(n uint64) {
	m.forwardedSpans.Add(n)
}

// RecordForwardError increments the counter for failed peer forwards.
func (m *Manager) RecordForwardError() {
	m.forwardErrors.Add(1)
}

// Status returns a live snapshot of cluster health and routing counters.
func (m *Manager) Status() ClusterStatus {
	dist := m.ring.TokenDistribution()

	m.mu.RLock()
	nodes := make([]PeerStatus, 0, 1+len(m.peers))
	nodes = append(nodes, PeerStatus{
		ID:       m.selfNode.ID,
		HTTPAddr: m.selfNode.HTTPAddr,
		Healthy:  true,
		IsSelf:   true,
		LastSeen: time.Now(),
		Tokens:   dist[m.selfNode.ID],
	})
	healthyCount := 1
	for _, ps := range m.peers {
		if ps.info.Healthy {
			healthyCount++
		}
		nodes = append(nodes, PeerStatus{
			ID:       ps.info.ID,
			HTTPAddr: ps.info.HTTPAddr,
			Healthy:  ps.info.Healthy,
			IsSelf:   false,
			LastSeen: ps.lastSeen,
			Tokens:   dist[ps.info.ID],
		})
	}
	m.mu.RUnlock()

	return ClusterStatus{
		NodeID:                 m.selfNode.ID,
		SelfURL:                m.selfNode.HTTPAddr,
		HealthyCount:           healthyCount,
		TotalCount:             len(nodes),
		Nodes:                  nodes,
		LocalSpans:             m.localSpans.Load(),
		ForwardedSpans:         m.forwardedSpans.Load(),
		ForwardErrors:          m.forwardErrors.Load(),
		ReceivedForwardedSpans: m.receivedForwardedSpans.Load(),
	}
}

func (m *Manager) rebuildRing() {
	m.mu.RLock()
	nodes := make([]NodeInfo, 0, 1+len(m.peers))
	nodes = append(nodes, m.selfNode)
	for _, ps := range m.peers {
		nodes = append(nodes, ps.info)
	}
	m.mu.RUnlock()
	m.ring.SetNodes(nodes)
}
