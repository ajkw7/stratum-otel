package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/ipc"

	"github.com/stratum-otel/collector/internal/ingest"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/query"
	"github.com/stratum-otel/collector/internal/storage"
)

func TestFederatedProfilesTypesAndFlamegraphMerge(t *testing.T) {
	nodes := startPeers(t, 2)
	for _, n := range nodes {
		n.fedQuery = query.NewFederatedEngine(query.NewEngine(n.store, n.nodeID), n.clusterMgr)
	}

	nodes[0].store.AppendProfiles([]model.ProfileSample{
		{
			TimestampUnixNano: 100,
			ServiceName:       "order-svc",
			ProfileType:       "cpu",
			Unit:              "nanoseconds",
			Stack:             "main;serve;encode",
			Value:             100,
			Count:             2,
			TraceID:           "tr-1",
		},
		{
			TimestampUnixNano: 100,
			ServiceName:       "order-svc",
			ProfileType:       "inuse_space",
			Unit:              "bytes",
			Stack:             "main;alloc",
			Value:             1024,
			Count:             1,
		},
	})
	nodes[1].store.AppendProfiles([]model.ProfileSample{
		{
			TimestampUnixNano: 120,
			ServiceName:       "payment-svc",
			ProfileType:       "cpu",
			Unit:              "nanoseconds",
			Stack:             "main;serve;encode",
			Value:             250,
			Count:             5,
			TraceID:           "tr-1",
		},
		{
			TimestampUnixNano: 120,
			ServiceName:       "payment-svc",
			ProfileType:       "cpu",
			Unit:              "nanoseconds",
			Stack:             "main;serve;db",
			Value:             150,
			Count:             3,
			TraceID:           "tr-1",
		},
	})

	// 1. Federated /api/v1/profiles/types merges services and sample counts across both nodes.
	rec := do(t, nodes[0].Handler(), http.MethodGet, "/api/v1/profiles/types", "", "Authorization", "Bearer "+testToken)
	if rec.Code != http.StatusOK {
		t.Fatalf("types: got %d %s", rec.Code, rec.Body.String())
	}
	var typesResp struct {
		ProfileTypes []query.ProfileTypeMeta `json:"profile_types"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &typesResp); err != nil {
		t.Fatal(err)
	}
	if len(typesResp.ProfileTypes) != 2 || typesResp.ProfileTypes[0].ProfileType != "cpu" || typesResp.ProfileTypes[0].SampleRows != 3 {
		t.Fatalf("unexpected federated profile types: %+v", typesResp.ProfileTypes)
	}

	// 2. Federated /api/v1/profiles/flamegraph merges node 0 + node 1 iteratively.
	rec = do(t, nodes[0].Handler(), http.MethodGet, "/api/v1/profiles/flamegraph?profile_type=cpu&trace_id=tr-1", "", "Authorization", "Bearer "+testToken)
	if rec.Code != http.StatusOK {
		t.Fatalf("flamegraph: got %d %s", rec.Code, rec.Body.String())
	}
	var fg query.FlamegraphResult
	if err := json.Unmarshal(rec.Body.Bytes(), &fg); err != nil {
		t.Fatal(err)
	}
	if fg.TotalValue != 500 || fg.SampleCount != 10 || len(fg.NodesQueried) != 2 {
		t.Fatalf("merged flamegraph mismatch: total=%d samples=%d nodes=%v", fg.TotalValue, fg.SampleCount, fg.NodesQueried)
	}
	if len(fg.TopFunctions) == 0 || fg.TopFunctions[0].Name != "encode" || fg.TopFunctions[0].Self != 350 {
		t.Errorf("expected encode as top function with Self=350, got %+v", fg.TopFunctions)
	}

	// 3. local_only=true returns only node 0's samples.
	rec = do(t, nodes[0].Handler(), http.MethodGet, "/api/v1/profiles/flamegraph?profile_type=cpu&local_only=true", "", "Authorization", "Bearer "+testToken)
	var localFG query.FlamegraphResult
	if err := json.Unmarshal(rec.Body.Bytes(), &localFG); err != nil {
		t.Fatal(err)
	}
	if localFG.TotalValue != 100 || len(localFG.NodesQueried) != 1 {
		t.Errorf("local_only flamegraph = total %d nodes %v, want 100 [node-0]", localFG.TotalValue, localFG.NodesQueried)
	}
}

func TestAPIPprofUploadArrowExportDemoAndSecurity(t *testing.T) {
	s := newTestServer(t, "n1")
	if err := s.Secure("s3cret", nil, []string{"https://ui.example"}); err != nil {
		t.Fatal(err)
	}
	h := s.Handler()

	// Auth required on profile endpoints.
	for _, path := range []string{"/api/v1/profiles/types", "/api/v1/profiles/flamegraph", "/api/v1/export/profiles.arrow"} {
		if code := do(t, h, http.MethodGet, path, "").Code; code != http.StatusUnauthorized {
			t.Errorf("%s without token: got %d, want 401", path, code)
		}
	}

	// Upload real Go heap profile via POST /api/v1/profiles/pprof.
	var heapBuf bytes.Buffer
	if err := pprof.WriteHeapProfile(&heapBuf); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/profiles/pprof?service=heap-svc", bytes.NewReader(heapBuf.Bytes()))
	req.Header.Set("Authorization", "Bearer s3cret")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("upload pprof: got %d %s", rec.Code, rec.Body.String())
	}

	// Export Arrow IPC stream.
	rec = do(t, h, http.MethodGet, "/api/v1/export/profiles.arrow?service=heap-svc", "", "Authorization", "Bearer s3cret")
	if rec.Code != http.StatusOK {
		t.Fatalf("export profiles.arrow: got %d", rec.Code)
	}
	reader, err := ipc.NewReader(bytes.NewReader(rec.Body.Bytes()))
	if err != nil {
		t.Fatalf("ipc.NewReader: %v", err)
	}
	defer reader.Release()
	if !reader.Next() || reader.RecordBatch().NumRows() == 0 {
		t.Fatal("expected non-empty Arrow IPC profile export")
	}

	// Demo generate emits profiles + flush reports flushed_profile_rows.
	rec = do(t, h, http.MethodPost, "/api/v1/demo/generate", `{"traces":4,"flush_now":true}`, "Authorization", "Bearer s3cret")
	if rec.Code != http.StatusOK {
		t.Fatalf("demo generate: got %d %s", rec.Code, rec.Body.String())
	}
	var demoResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &demoResp); err != nil {
		t.Fatal(err)
	}
	if n, _ := demoResp["profiles_generated"].(float64); n <= 0 {
		t.Errorf("expected demo to generate profiles, got %+v", demoResp)
	}

	rec = do(t, h, http.MethodPost, "/api/v1/storage/flush", `{}`, "Authorization", "Bearer s3cret")
	if rec.Code != http.StatusOK {
		t.Fatalf("storage flush: got %d", rec.Code)
	}
	var flushResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &flushResp); err != nil {
		t.Fatal(err)
	}
	if n, _ := flushResp["flushed_profile_rows"].(float64); n <= 0 {
		t.Errorf("expected flushed_profile_rows > 0, got %+v", flushResp)
	}
}

func getFlamegraph(t *testing.T, s *Server, params string) query.FlamegraphResult {
	t.Helper()
	rec := do(t, s.Handler(), http.MethodGet, "/api/v1/profiles/flamegraph?"+params, "", "Authorization", "Bearer "+testToken)
	var fg query.FlamegraphResult
	if err := json.Unmarshal(rec.Body.Bytes(), &fg); rec.Code != http.StatusOK || err != nil {
		t.Fatalf("flamegraph %s: got %d %s", params, rec.Code, rec.Body)
	}
	return fg
}

// Whichever node is asked, and whatever it has itself, the default is the same and complete.
func TestFederatedFlamegraphShowsOnePairOfTypeAndUnit(t *testing.T) {
	nodes := startPeers(t, 3)
	for _, n := range nodes {
		n.fedQuery = query.NewFederatedEngine(query.NewEngine(n.store, n.nodeID), n.clusterMgr)
	}
	sample := func(profileType, unit, trace string, value int64) model.ProfileSample {
		return model.ProfileSample{
			TimestampUnixNano: 100, ServiceName: "svc", ProfileType: profileType, Unit: unit, Stack: "main;f", TraceID: trace, Value: value, Count: 1,
		}
	}
	// The first node has nothing, the others would choose differently on their own.
	nodes[1].store.AppendProfiles([]model.ProfileSample{sample("alloc_space", "bytes", "t1", 1000), sample("cpu", "count", "", 7)})
	nodes[2].store.AppendProfiles([]model.ProfileSample{sample("cpu", "nanoseconds", "", 10_000_000), sample("alloc_space", "bytes", "", 500), sample("zz", "count", "t1", 3)})

	for _, n := range nodes {
		for _, tc := range []struct {
			params, wantType, wantUnit string
			total                      int64
		}{
			{"", "cpu", "nanoseconds", 10_000_000},
			{"profile_type=cpu", "cpu", "nanoseconds", 10_000_000},
			{"profile_type=cpu&unit=count", "cpu", "count", 7},
			{"unit=count", "cpu", "count", 7},
			{"profile_type=alloc_space", "alloc_space", "bytes", 1500},
			{"trace_id=t1", "alloc_space", "bytes", 1000},
			{"profile_type=none", "none", "", 0},
		} {
			fg := getFlamegraph(t, n, tc.params)
			if fg.ProfileType != tc.wantType || fg.Unit != tc.wantUnit || fg.TotalValue != tc.total || len(fg.NodesQueried) != 3 {
				t.Errorf("%s asked for %q: got %d of %s in %q from %v", n.nodeID, tc.params, fg.TotalValue, fg.ProfileType, fg.Unit, fg.NodesQueried)
			}
		}

		rec := do(t, n.Handler(), http.MethodGet, "/api/v1/profiles/types", "", "Authorization", "Bearer "+testToken)
		var resp struct {
			ProfileTypes []query.ProfileTypeMeta `json:"profile_types"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		var pairs []string
		for _, m := range resp.ProfileTypes {
			pairs = append(pairs, m.ProfileType+"/"+m.Unit)
		}
		// The UI preselects the first, which must be the default of the server.
		if want := []string{"cpu/nanoseconds", "cpu/count", "alloc_space/bytes", "zz/count"}; !slices.Equal(pairs, want) {
			t.Errorf("%s lists %v, want %v", n.nodeID, pairs, want)
		}
	}
}

func TestAPIProfileUploadLimits(t *testing.T) {
	s := newTestServer(t, "n1")
	s.LimitMemory(ingest.NewMemoryLimiter(1<<20, func() int64 { return 1 }))
	upload := func(body string) int {
		return do(t, s.Handler(), http.MethodPost, "/api/v1/profiles/pprof", body, "Content-Type", "text/plain").Code
	}
	if code := upload(strings.Repeat("\n", 300000)); code != http.StatusRequestEntityTooLarge {
		t.Errorf("too many lines: got %d, want 413", code)
	}
	var stacks strings.Builder
	for i := range 10000 {
		fmt.Fprintf(&stacks, "main;f%d 1\n", i)
	}
	if code := upload(stacks.String()); code != http.StatusServiceUnavailable {
		t.Errorf("more than the free memory: got %d, want 503", code)
	}
	if code := upload("main;f 1\n"); code != http.StatusOK {
		t.Errorf("a small profile: got %d", code)
	}
}

func TestDemoProfilesAreLogged(t *testing.T) {
	s := newTestServer(t, "n1")
	dir := t.TempDir()
	open := func(s *Server) *ingest.WAL {
		wal, err := ingest.OpenWAL(dir, ingest.WALOptions{MaxBytes: 16 << 20, SyncInterval: -1})
		if err != nil {
			t.Fatal(err)
		}
		if err := ingest.Recover(wal, s.store, s.sampler, 1<<30); err != nil {
			t.Fatal(err)
		}
		return wal
	}
	wal := open(s)
	s.SetWAL(wal)
	if rec := do(t, s.Handler(), http.MethodPost, "/api/v1/demo/generate", `{"traces":2}`); rec.Code != http.StatusOK {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	wal.Close()

	restarted := newTestServer(t, "n1")
	defer open(restarted).Close()
	before, _ := s.store.QueryProfiles(storage.ProfileFilter{})
	after, _ := restarted.store.QueryProfiles(storage.ProfileFilter{})
	if len(before) == 0 || len(after) != len(before) {
		t.Errorf("%d of %d demo profile samples were recovered", len(after), len(before))
	}
}
