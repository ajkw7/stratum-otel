package cluster

import (
	"fmt"
	"testing"
)

func TestHashRingConsistencyAndDistribution(t *testing.T) {
	ring := NewHashRing(64)
	ring.SetNodes([]NodeInfo{
		{ID: "node-1", HTTPAddr: "http://127.0.0.1:8081", Healthy: true},
		{ID: "node-2", HTTPAddr: "http://127.0.0.1:8082", Healthy: true},
		{ID: "node-3", HTTPAddr: "http://127.0.0.1:8083", Healthy: true},
	})

	counts := map[string]int{}
	for i := 0; i < 300; i++ {
		traceID := fmt.Sprintf("trace-%04d", i)
		owner1, ok := ring.Owner(traceID)
		if !ok {
			t.Fatalf("expected owner for %s", traceID)
		}
		owner2, _ := ring.Owner(traceID)
		if owner1.ID != owner2.ID {
			t.Fatalf("non-deterministic routing for %s: %s vs %s", traceID, owner1.ID, owner2.ID)
		}
		counts[owner1.ID]++
	}

	for _, id := range []string{"node-1", "node-2", "node-3"} {
		if counts[id] < 50 {
			t.Fatalf("uneven distribution for %s: got %d/300 (%v)", id, counts[id], counts)
		}
	}

	// Unhealthy nodes must be excluded from ownership.
	ring.SetNodes([]NodeInfo{
		{ID: "node-1", HTTPAddr: "http://127.0.0.1:8081", Healthy: true},
		{ID: "node-2", HTTPAddr: "http://127.0.0.1:8082", Healthy: false},
		{ID: "node-3", HTTPAddr: "http://127.0.0.1:8083", Healthy: true},
	})
	for i := 0; i < 50; i++ {
		owner, ok := ring.Owner(fmt.Sprintf("trace-%d", i))
		if !ok || owner.ID == "node-2" {
			t.Fatalf("expected unhealthy node-2 to be skipped, got %+v", owner)
		}
	}
}
