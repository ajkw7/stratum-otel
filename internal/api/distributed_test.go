package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/query"
	"github.com/stratum-otel/collector/internal/sampler"
	"github.com/stratum-otel/collector/internal/storage"
)

type testNode struct {
	id         string
	store      *storage.Store
	sampler    *sampler.Engine
	clusterMgr *cluster.Manager
	router     *cluster.SpanRouter
	httpSrv    *httptest.Server
}

func TestThreeNodeDistributedTailSampling(t *testing.T) {
	nodeIDs := []string{"node-1", "node-2", "node-3"}
	nodes := make([]*testNode, len(nodeIDs))

	// First create httptest servers with placeholder handlers so we know all URLs.
	for i, id := range nodeIDs {
		nodes[i] = &testNode{
			id:      id,
			httpSrv: httptest.NewServer(http.NotFoundHandler()),
		}
		defer nodes[i].httpSrv.Close()
	}

	for i, n := range nodes {
		var peers []config.PeerConfig
		for j, other := range nodes {
			if i == j {
				continue
			}
			peers = append(peers, config.PeerConfig{
				ID:       other.id,
				HTTPAddr: other.httpSrv.URL,
			})
		}

		store, err := storage.NewStore(t.TempDir(), config.StorageConfig{
			FlushInterval: time.Hour,
			MaxBatchRows:  1000,
			Compression:   "snappy",
		})
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()

		samp := sampler.NewEngine(config.SamplerConfig{
			DecisionWait:       60 * time.Millisecond,
			DecisionTick:       20 * time.Millisecond,
			MaxBufferedTraces:  1000,
			ErrorPolicy:        true,
			LatencyThresholdMs: 5000,
			ProbabilisticRate:  0.0, // only keep traces with an ERROR span!
		}, func(spans []model.Span) {
			store.AppendSpans(spans)
		})
		samp.Start()
		defer samp.Close()

		cm := cluster.NewManager(n.id, n.httpSrv.URL, peers)
		defer cm.Close()
		router := cluster.NewSpanRouter(cm, samp.Ingest)
		localQ := query.NewEngine(store, n.id)
		fedQ := query.NewFederatedEngine(localQ, cm)
		apiSrv := NewServer(n.id, store, samp, cm, router, fedQ)

		n.store = store
		n.sampler = samp
		n.clusterMgr = cm
		n.router = router
		n.httpSrv.Config.Handler = apiSrv.Handler()
	}

	traceID := "deadbeef01020304deadbeef05060708"
	now := time.Now().UnixNano()

	// Scatter 3 spans of the SAME trace across 3 DIFFERENT collector nodes.
	// Only span 3 has ERROR status; tail sampling keeps all 3 ONLY if routing converges them on one node!
	nodes[0].router.Route(context.Background(), []model.Span{{
		TraceID:           traceID,
		SpanID:            "span-root",
		ServiceName:       "api-gateway",
		Name:              "POST /pay",
		StartTimeUnixNano: now,
		EndTimeUnixNano:   now + 100e6,
		DurationNs:        100e6,
		StatusCode:        "OK",
	}})
	nodes[1].router.Route(context.Background(), []model.Span{{
		TraceID:           traceID,
		SpanID:            "span-child",
		ParentSpanID:      "span-root",
		ServiceName:       "order-svc",
		Name:              "CreateOrder",
		StartTimeUnixNano: now + 10e6,
		EndTimeUnixNano:   now + 90e6,
		DurationNs:        80e6,
		StatusCode:        "OK",
	}})
	nodes[2].router.Route(context.Background(), []model.Span{{
		TraceID:           traceID,
		SpanID:            "span-err",
		ParentSpanID:      "span-child",
		ServiceName:       "payment-svc",
		Name:              "Charge",
		StartTimeUnixNano: now + 20e6,
		EndTimeUnixNano:   now + 80e6,
		DurationNs:        60e6,
		StatusCode:        "ERROR",
		StatusMessage:     "declined",
	}})

	// Wait for tail-sampling decision wait across all nodes, then flush Parquet.
	time.Sleep(180 * time.Millisecond)
	for _, n := range nodes {
		n.sampler.FlushAll()
		if _, _, err := n.store.FlushNow(); err != nil {
			t.Fatal(err)
		}
	}

	// Determine the owner node and pick a DIFFERENT (non-owner) node for the federated query.
	owner, ok := nodes[0].clusterMgr.Ring().Owner(traceID)
	if !ok {
		t.Fatal("no ring owner found")
	}
	nonOwner := nodes[0]
	if nonOwner.id == owner.ID {
		nonOwner = nodes[1]
	}

	// Query the non-owner node's federated trace detail endpoint.
	resp, err := http.Get(fmt.Sprintf("%s/api/v1/traces/%s", nonOwner.httpSrv.URL, traceID))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from non-owner %s (owner=%s), got %d", nonOwner.id, owner.ID, resp.StatusCode)
	}

	var detail query.TraceDetail
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil {
		t.Fatal(err)
	}
	if len(detail.Spans) != 3 {
		t.Fatalf("expected all 3 spans converged on owner=%s, got %d spans: %+v", owner.ID, len(detail.Spans), detail.Spans)
	}
	for _, ws := range detail.Spans {
		if ws.Span.SamplingPolicy != "error" {
			t.Fatalf("expected sampling_policy=error, got %q on span %s", ws.Span.SamplingPolicy, ws.Span.SpanID)
		}
	}
}
