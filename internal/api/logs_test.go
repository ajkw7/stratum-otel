package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/query"
)

func TestLogsAreQueriedOnAllNodes(t *testing.T) {
	nodes := startPeers(t, 2)
	for i, n := range nodes {
		n.fedQuery = query.NewFederatedEngine(query.NewEngine(n.store, n.nodeID), n.clusterMgr)
		n.store.AppendLogs([]model.LogRecord{
			{TimestampUnixNano: int64(10 + i), SeverityNumber: 17, Body: "failed"},
			{TimestampUnixNano: int64(20 + i), SeverityNumber: 9, Body: "fine"},
		})
	}
	get := func(query string) (times []int64) {
		t.Helper()
		rec := do(t, nodes[0].Handler(), "GET", "/api/v1/logs?"+query, "", "Authorization", "Bearer "+testToken)
		var res struct {
			Logs []model.LogRecord `json:"logs"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil || rec.Code != http.StatusOK || res.Logs == nil {
			t.Fatalf("%s: got %d %s", query, rec.Code, rec.Body)
		}
		for _, r := range res.Logs {
			times = append(times, r.TimestampUnixNano)
		}
		return times
	}
	for query, want := range map[string][]int64{
		"":                                {21, 20, 11, 10},
		"limit=3":                         {21, 20, 11},
		"min_severity=error":              {11, 10},
		"min_severity=17&local_only=true": {10},
		"q=FINE":                          {21, 20},
		"q=nothing":                       {},
	} {
		got := get(query)
		if len(got) != len(want) {
			t.Errorf("%s: got %v, want %v", query, got, want)
			continue
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("%s: got %v, want %v", query, got, want)
			}
		}
	}
	if code := do(t, nodes[0].Handler(), "GET", "/api/v1/logs?min_severity=loud", "", "Authorization", "Bearer "+testToken).Code; code != http.StatusBadRequest {
		t.Errorf("unknown severity: got %d", code)
	}
}
