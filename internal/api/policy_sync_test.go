package api

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/sampler"
)

const testToken = "s3cret"

// startPeers starts n nodes that know each other and share a token. They sync only when told to.
func startPeers(t *testing.T, n int) []*Server {
	t.Helper()
	ids := []string{"n1", "n2", "n3"}[:n]
	nodes := make([]*Server, n)
	for i := range nodes {
		// The addresses are known only after the start, so the peers are filled in afterwards.
		nodes[i] = newTestServer(t, ids[i])
		if err := nodes[i].Secure(testToken, nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := nodes[i].Start("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = nodes[i].Stop(context.Background()) })
	}
	for i := range nodes {
		var peers []config.PeerConfig
		for j := range nodes {
			if i != j {
				peers = append(peers, config.PeerConfig{ID: ids[j], HTTPAddr: "http://" + nodes[j].Addr()})
			}
		}
		connect(nodes[i], testToken, peers...)
	}
	return nodes
}

func connect(s *Server, token string, peers ...config.PeerConfig) {
	s.clusterMgr = newManager(s.nodeID, token, peers)
	s.policySync = newPolicySync(s.clusterMgr)
}

func setRate(t *testing.T, s *Server, body string) {
	t.Helper()
	rec := do(t, s.Handler(), "PUT", "/api/v1/sampler/policies", body, "Authorization", "Bearer "+testToken)
	if rec.Code != http.StatusOK {
		t.Fatalf("%s: got %d %s", body, rec.Code, rec.Body)
	}
}

func rate(s *Server) float64 { return s.sampler.Stats().Config.ProbabilisticRate }

func TestPolicyChangesReachAllNodes(t *testing.T) {
	nodes := startPeers(t, 3)
	for _, n := range nodes {
		n.StartPolicySync(time.Hour) // so what arrives was sent because of the change
	}
	setRate(t, nodes[1], `{"probabilistic_rate": 0.25}`)
	for i, n := range nodes {
		for deadline := time.Now().Add(10 * time.Second); rate(n) != 0.25; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("node %d still has %v", i, rate(n))
			}
		}
	}
}

func TestNewerPolicyChangesWin(t *testing.T) {
	nodes := startPeers(t, 3)
	setRate(t, nodes[0], `{"probabilistic_rate": 0.1, "latency_threshold_ms": 100}`)
	nodes[0].syncPolicies()
	setRate(t, nodes[1], `{"probabilistic_rate": 0.2}`) // knows the first one
	old := nodes[0].policies
	nodes[0].syncPolicies() // sends the older rate, gets the newer one back
	nodes[2].syncPolicies()
	for i, n := range nodes {
		if cfg := n.sampler.Stats().Config; cfg.ProbabilisticRate != 0.2 || cfg.LatencyThresholdMs != 100 {
			t.Errorf("node %d: %+v", i, cfg)
		}
	}
	// A node that still has the older rate cannot bring it back.
	if _, err := nodes[2].mergePolicies(old); err != nil || rate(nodes[2]) != 0.2 {
		t.Errorf("rate %v, %v", rate(nodes[2]), err)
	}
}

func TestConcurrentPolicyChangesConverge(t *testing.T) {
	nodes := startPeers(t, 3)
	setRate(t, nodes[0], `{"probabilistic_rate": 0.1, "error_policy": true}`)
	setRate(t, nodes[1], `{"probabilistic_rate": 0.2, "latency_threshold_ms": 7}`)
	for range 2 {
		for _, n := range nodes {
			n.syncPolicies()
		}
	}
	for i, n := range nodes {
		cfg := n.sampler.Stats().Config
		if cfg.ProbabilisticRate != rate(nodes[0]) || !cfg.ErrorPolicy || cfg.LatencyThresholdMs != 7 {
			t.Errorf("node %d: %+v, node 0 has rate %v", i, cfg, rate(nodes[0]))
		}
	}
}

func TestRejoiningNodeCatchesUp(t *testing.T) {
	nodes := startPeers(t, 2)
	path := filepath.Join(t.TempDir(), "policies.json")
	if err := nodes[1].SavePoliciesTo(path); err != nil {
		t.Fatal(err)
	}
	setRate(t, nodes[1], `{"probabilistic_rate": 0.1}`)
	nodes[1].syncPolicies()
	if err := nodes[1].Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	setRate(t, nodes[0], `{"probabilistic_rate": 0.9}`)

	again := newTestServer(t, "n2")
	if err := again.SavePoliciesTo(path); err != nil {
		t.Fatal(err)
	}
	connect(again, testToken, config.PeerConfig{ID: "n1", HTTPAddr: "http://" + nodes[0].Addr()})
	again.syncPolicies()
	if rate(again) != 0.9 || rate(nodes[0]) != 0.9 {
		t.Errorf("rejoined: %v, other: %v", rate(again), rate(nodes[0]))
	}
	if saved, err := sampler.LoadSharedPolicies(path); err != nil || string(saved["probabilistic_rate"].Value) != "0.9" {
		t.Errorf("saved %v, %v", saved, err)
	}
}

func TestPolicyExchangeNeedsTheToken(t *testing.T) {
	nodes := startPeers(t, 1)
	stranger := newTestServer(t, "x")
	connect(stranger, "wrong", config.PeerConfig{ID: "n1", HTTPAddr: "http://" + nodes[0].Addr()})
	if _, err := stranger.applyPolicies(stranger.policies.Change(sampler.PolicyChange{"probabilistic_rate": []byte("0")}, "x"), nil); err != nil {
		t.Fatal(err)
	}
	if err := stranger.syncPoliciesWith(stranger.clusterMgr.HealthyRemotePeers()[0]); err == nil || rate(nodes[0]) != 1 {
		t.Errorf("a wrong token was accepted: %v, rate %v", err, rate(nodes[0]))
	}
}

func TestInvalidPeerPoliciesAreRefused(t *testing.T) {
	s := newTestServer(t, "n1")
	for _, body := range []string{
		`[]`,
		`{"probabilistic_rate": {"value": 0.5}}`,
		`{"probabilistic_rate": {"value": 0.5, "version": {"counter": 18446744073709551615, "node": "x"}}}`,
		`{"probabilistic_rate": {"value": "x", "version": {"counter": 1, "node": "x"}}}`,
	} {
		if code := do(t, s.Handler(), "POST", policySyncPath, body).Code; code != http.StatusBadRequest {
			t.Errorf("%s: got %d", body, code)
		}
	}
	if rate(s) != 1 || len(s.policies) != 0 {
		t.Errorf("rate %v, policies %v", rate(s), s.policies)
	}
}

// Files saved by earlier versions have no versions. Their settings stay on the node, as before, until
// somebody changes them.
func TestPoliciesSavedByEarlierVersionsStayLocal(t *testing.T) {
	nodes := startPeers(t, 2)
	path := filepath.Join(t.TempDir(), "policies.json")
	if err := os.WriteFile(path, []byte(`{"probabilistic_rate": 0.3, "latency_threshold_ms": 9}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := nodes[0].SavePoliciesTo(path); err != nil {
		t.Fatal(err)
	}
	nodes[0].syncPolicies()
	if rate(nodes[1]) != 1 {
		t.Errorf("the unversioned rate was shared: %v", rate(nodes[1]))
	}
	setRate(t, nodes[1], `{"probabilistic_rate": 0.4}`)
	nodes[1].syncPolicies()
	if rate(nodes[0]) != 0.4 {
		t.Errorf("the versioned rate lost: %v", rate(nodes[0]))
	}
	saved, err := sampler.LoadSavedPolicies(path)
	if err != nil || len(saved) != 2 || string(saved["latency_threshold_ms"]) != "9" {
		t.Errorf("saved %v, %v", saved, err)
	}
}
