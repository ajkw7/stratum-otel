package query

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/storage"
)

func engineWith(t *testing.T, id string, values []float64) *Engine {
	t.Helper()
	store, err := storage.NewStore(t.TempDir(), config.StorageConfig{FlushInterval: time.Hour, MaxBatchRows: 100000})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	pts := make([]model.MetricPoint, len(values))
	for i, v := range values {
		pts[i] = model.MetricPoint{TimestampUnixNano: int64(1_700_000_000) * 1e9, ServiceName: "api", Name: "latency", Value: v}
	}
	store.AppendMetrics(pts)
	return NewEngine(store, id)
}

// servePeer answers metric queries like a collector. Peers of the previous version (old) ignore
// the partials parameter.
func servePeer(t *testing.T, eng *Engine, old bool) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		step, _ := strconv.ParseInt(q.Get("step"), 10, 64)
		res, err := eng.QueryMetrics(MetricQuery{
			Name: q.Get("name"), StepSeconds: step, Aggregation: q.Get("agg"),
			Partials: !old && q.Get("partials") == "true",
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(res)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func federatedValue(t *testing.T, local *Engine, peerURL, agg string) float64 {
	t.Helper()
	mgr := cluster.NewManager("self", "", []config.PeerConfig{{ID: "peer", HTTPAddr: peerURL}})
	raw := url.Values{"name": {"latency"}, "step": {"60"}, "agg": {agg}}
	res, err := NewFederatedEngine(local, mgr).QueryMetrics(context.Background(),
		MetricQuery{Name: "latency", StepSeconds: 60, Aggregation: agg}, raw, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.NodesQueried) != 2 || len(res.Series) != 1 || len(res.Series[0].Points) != 1 {
		t.Fatalf("agg=%s: unexpected result %+v", agg, res)
	}
	return res.Series[0].Points[0].Value
}

func TestFederatedMetricsMatchASingleNode(t *testing.T) {
	// Uneven sizes, so averaging per-node averages gives a wrong answer.
	localVals := []float64{10, 20}
	var peerVals []float64
	for i := 1; i <= 50; i++ {
		peerVals = append(peerVals, float64(i*3))
	}
	local, peer := engineWith(t, "self", localVals), engineWith(t, "peer", peerVals)
	all := engineWith(t, "all", append(append([]float64(nil), localVals...), peerVals...))

	for _, old := range []bool{false, true} {
		peerURL := servePeer(t, peer, old)
		for _, agg := range []string{"count", "sum", "min", "max", "avg", "AVG", "p95"} {
			want, err := all.QueryMetrics(MetricQuery{Name: "latency", StepSeconds: 60, Aggregation: agg})
			if err != nil {
				t.Fatal(err)
			}
			got := federatedValue(t, local, peerURL, agg)
			tolerance := 1e-9
			if old && agg == "p95" {
				tolerance = 10 // the previous version cannot supply its samples
			}
			if math.Abs(got-want.Series[0].Points[0].Value) > tolerance {
				t.Errorf("old=%v agg=%s: got %v, a single node gives %v", old, agg, got, want.Series[0].Points[0].Value)
			}
		}
	}
}

func TestMergedPercentileOfLargeBuckets(t *testing.T) {
	var a, b, all []float64
	for i := 0; i < 20000; i++ {
		v := float64((i * 7919) % 20000)
		if i%4 == 0 {
			a = append(a, v)
		} else {
			b = append(b, v+5000)
			v += 5000
		}
		all = append(all, v)
	}
	var pts []TimeSeriesPoint
	for _, vals := range [][]float64{a, b} {
		var pt TimeSeriesPoint
		addPartials(&pt, vals, "p95")
		if len(pt.Samples) > maxPartialSamples {
			t.Fatalf("sent %d samples", len(pt.Samples))
		}
		pts = append(pts, pt)
	}
	got, want := mergePoints(pts, "p95"), aggregate(all, "p95")
	if math.Abs(got-want) > 50 {
		t.Fatalf("got %v want about %v", got, want)
	}
}

func TestValuesThatJSONCannotHoldAreLeftOut(t *testing.T) {
	values := []float64{math.NaN(), 1, math.Inf(1), 3, math.Inf(-1)}
	for _, agg := range []string{"count", "sum", "min", "max", "avg", "p95"} {
		plain := engineWith(t, "plain", []float64{1, 3, 1, 3})
		want, err := plain.QueryMetrics(MetricQuery{Name: "latency", StepSeconds: 60, Aggregation: agg})
		if err != nil {
			t.Fatal(err)
		}
		peerURL := servePeer(t, engineWith(t, "peer", values), false)
		if got := federatedValue(t, engineWith(t, "self", values), peerURL, agg); got != want.Series[0].Points[0].Value {
			t.Errorf("%s: got %v, want %v", agg, got, want.Series[0].Points[0].Value)
		}
	}

	huge := []float64{math.MaxFloat64, math.MaxFloat64}
	res, err := engineWith(t, "huge", huge).QueryMetrics(MetricQuery{Name: "latency", StepSeconds: 60, Aggregation: "sum"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := json.Marshal(res); err != nil {
		t.Errorf("overflowing sum: %v", err)
	}
}

func TestMetricNamesListTheServicesOfAllNodes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"metrics":[{"name":"latency","services":["web","api"]},{"name":"other","services":["db"]}]}`))
	}))
	defer srv.Close()
	mgr := cluster.NewManager("self", "", []config.PeerConfig{{ID: "peer", HTTPAddr: srv.URL}})
	got, err := NewFederatedEngine(engineWith(t, "self", []float64{1}), mgr).ListMetricNames(context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || !slices.Equal(got[0].Services, []string{"api", "web"}) || !slices.Equal(got[1].Services, []string{"db"}) {
		t.Fatalf("got %+v", got)
	}
}
