package cluster

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stratum-otel/collector/internal/config"
)

func TestPeerIsRemovedOnlyAfterSeveralFailedProbes(t *testing.T) {
	var down atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()
	m := NewManager("self", "", []config.PeerConfig{{ID: "peer", HTTPAddr: srv.URL}})

	probe := func(isDown, wantInRing bool) {
		t.Helper()
		down.Store(isDown)
		m.ProbePeers(context.Background())
		inRing := m.Ring().TokenDistribution()["peer"] > 0
		if inRing != wantInRing || (len(m.HealthyRemotePeers()) == 1) != wantInRing {
			t.Fatalf("in ring: %v, healthy peers: %v, want %v", inRing, m.HealthyRemotePeers(), wantInRing)
		}
	}
	probe(true, true)
	probe(true, true)
	probe(false, true) // starts the count again
	probe(true, true)
	probe(true, true)
	probe(true, false)
	probe(true, false)
	probe(false, true) // one success is enough to return

	m.SetFailureThreshold(1)
	probe(true, false)
}
