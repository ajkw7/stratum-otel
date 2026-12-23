package query

import (
	"context"
	"net/url"
	"sort"
	"sync"

	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/storage"
)

const (
	defaultLogLimit = 200
	maxLogLimit     = 10000
)

// LogSearchResult holds the matching log records, newest first, and participating node IDs.
type LogSearchResult struct {
	Logs         []model.LogRecord `json:"logs"`
	NodesQueried []string          `json:"nodes_queried"`
}

// QueryLogs returns the newest log records in local storage that match filter.
func (e *Engine) QueryLogs(filter storage.LogFilter, limit int) ([]model.LogRecord, error) {
	records, err := e.store.QueryLogs(filter)
	if err != nil {
		return nil, err
	}
	return newestLogs(records, limit), nil
}

func newestLogs(records []model.LogRecord, limit int) []model.LogRecord {
	if limit <= 0 {
		limit = defaultLogLimit
	}
	sort.SliceStable(records, func(i, j int) bool {
		return records[i].TimestampUnixNano > records[j].TimestampUnixNano
	})
	return append([]model.LogRecord{}, records[:min(len(records), limit, maxLogLimit)]...)
}

// QueryLogs searches local storage and optionally fans out to healthy remote peers. Log records are
// stored on the node that received them.
func (f *FederatedEngine) QueryLogs(ctx context.Context, filter storage.LogFilter, limit int, rawQuery url.Values, localOnly bool) (*LogSearchResult, error) {
	records, err := f.local.QueryLogs(filter, limit)
	if err != nil {
		return nil, err
	}
	res := &LogSearchResult{Logs: records, NodesQueried: []string{f.clusterMgr.Self().ID}}
	if localOnly {
		return res, nil
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, peer := range f.clusterMgr.HealthyRemotePeers() {
		wg.Add(1)
		go func(p cluster.NodeInfo) {
			defer wg.Done()
			q := cloneQuery(rawQuery)
			q.Set("local_only", "true")
			var resp LogSearchResult
			if err := f.getJSON(ctx, p.HTTPAddr+"/api/v1/logs?"+q.Encode(), &resp); err == nil {
				mu.Lock()
				defer mu.Unlock()
				res.NodesQueried = append(res.NodesQueried, p.ID)
				res.Logs = append(res.Logs, resp.Logs...)
			}
		}(peer)
	}
	wg.Wait()
	res.Logs = newestLogs(res.Logs, limit)
	return res, nil
}
