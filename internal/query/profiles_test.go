package query

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/storage"
)

func TestFlamegraphBuildRecursiveTopFunctionsAndDepthCap(t *testing.T) {
	st, err := storage.NewStore(t.TempDir(), config.StorageConfig{FlushInterval: time.Hour, MaxBatchRows: 1000})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	st.AppendProfiles([]model.ProfileSample{
		{
			TimestampUnixNano: 100,
			ServiceName:       "svc",
			ProfileType:       "cpu",
			Unit:              "nanoseconds",
			Stack:             "main;rec;rec;leafA",
			Value:             60,
			Count:             3,
		},
		{
			TimestampUnixNano: 100,
			ServiceName:       "svc",
			ProfileType:       "cpu",
			Unit:              "nanoseconds",
			Stack:             "main;other;leafB",
			Value:             40,
			Count:             2,
		},
	})

	eng := NewEngine(st, "n1")
	fg, err := eng.QueryFlamegraph(storage.ProfileFilter{ProfileType: "cpu"}, 64)
	if err != nil {
		t.Fatal(err)
	}
	if fg.TotalValue != 100 || fg.SampleCount != 5 || fg.MaxDepth != 4 {
		t.Fatalf("unexpected totals: %+v", fg)
	}
	// Root children sorted by Total desc: only "main" under root.
	root := fg.Nodes[0]
	if len(root.Children) != 1 || fg.Nodes[root.Children[0]].Name != "main" {
		t.Fatalf("unexpected root children: %+v", root)
	}
	mainNode := fg.Nodes[root.Children[0]]
	if len(mainNode.Children) != 2 || fg.Nodes[mainNode.Children[0]].Name != "rec" || fg.Nodes[mainNode.Children[1]].Name != "other" {
		t.Fatalf("children not sorted by total desc: %+v", mainNode.Children)
	}

	// Verify recursive function "rec" Total is 60 (NOT double-counted as 120) and Self is 0.
	fnByName := make(map[string]FunctionSummary)
	for _, fn := range fg.TopFunctions {
		fnByName[fn.Name] = fn
	}
	if fnByName["rec"].Total != 60 || fnByName["rec"].Self != 0 {
		t.Errorf("recursive function rec stats = %+v, want Total=60 Self=0", fnByName["rec"])
	}
	if fg.TopFunctions[0].Name != "leafA" || fg.TopFunctions[0].Self != 60 {
		t.Errorf("top function = %+v, want leafA Self=60", fg.TopFunctions[0])
	}

	// Verify maxDepth cap rolls deeper frames into boundary node's Self.
	capped, err := eng.QueryFlamegraph(storage.ProfileFilter{ProfileType: "cpu"}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if capped.MaxDepth != 2 || capped.TotalValue != 100 {
		t.Errorf("capped depth=%d total=%d, want depth=2 total=100", capped.MaxDepth, capped.TotalValue)
	}
}

func newProfileEngine(t *testing.T, dir string, cfg config.StorageConfig) (*storage.Store, *Engine) {
	t.Helper()
	cfg.FlushInterval, cfg.MaxBatchRows = time.Hour, 1000
	st, err := storage.NewStore(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, NewEngine(st, "n1")
}

func sample(service, profileType, unit, stack string, value int64) model.ProfileSample {
	return model.ProfileSample{
		TimestampUnixNano: 100, ServiceName: service, ProfileType: profileType, Unit: unit, Stack: stack, Value: value, Count: 1,
	}
}

func TestFlamegraphNeverMixesUnits(t *testing.T) {
	st, eng := newProfileEngine(t, t.TempDir(), config.StorageConfig{})
	st.AppendProfiles([]model.ProfileSample{
		sample("a", "cpu", "count", "main;f", 7),
		sample("a", "cpu", "nanoseconds", "main;f", 10_000_000),
		sample("a", "alloc_space", "bytes", "main;f", 5),
	})
	for _, tc := range []struct {
		profileType, unit string
		wantType, wantU   string
		total             int64
	}{
		{"", "", "cpu", "nanoseconds", 10_000_000},
		{"cpu", "", "cpu", "nanoseconds", 10_000_000},
		{"cpu", "count", "cpu", "count", 7},
		{"", "count", "cpu", "count", 7},
		{"alloc_space", "", "alloc_space", "bytes", 5},
		{"alloc_space", "count", "alloc_space", "count", 0},
	} {
		fg, err := eng.QueryFlamegraph(storage.ProfileFilter{ProfileType: tc.profileType, Unit: tc.unit}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if fg.ProfileType != tc.wantType || fg.Unit != tc.wantU || fg.TotalValue != tc.total {
			t.Errorf("type %q unit %q: got %d of %s in %s", tc.profileType, tc.unit, fg.TotalValue, fg.ProfileType, fg.Unit)
		}
	}
}

func TestDeepStacksCreditTheLeaf(t *testing.T) {
	frames := make([]string, 200)
	for i := range frames {
		frames[i] = "f" + strconv.Itoa(i)
	}
	folded := []byte(strings.Join(frames, ";") + " 100\n" + strings.Join(frames[:199], ";") + ";other 50\nf0;short 1\n")
	rows, err := model.DecodeFoldedStacks(folded, model.PprofDecodeOptions{ServiceName: "a"})
	if err != nil {
		t.Fatal(err)
	}
	st, eng := newProfileEngine(t, t.TempDir(), config.StorageConfig{})
	st.AppendProfiles(rows)
	for _, depth := range []int{0, 1, 2, 3, 10, 127, 128, 1000} {
		fg, err := eng.QueryFlamegraph(storage.ProfileFilter{}, depth)
		if err != nil {
			t.Fatal(err)
		}
		peer, err := eng.QueryFlamegraph(storage.ProfileFilter{}, depth)
		if err != nil {
			t.Fatal(err)
		}
		merged := newFlameArena(clampFlameDepth(depth))
		merged.mergeTree(fg.Nodes)
		merged.mergeTree(peer.Nodes)
		for what, tc := range map[string]struct {
			res   *FlamegraphResult
			times int64
		}{"local": {fg, 1}, "merged": {merged.finalize("cpu", "count", nil), 2}} {
			self := make(map[string]int64)
			for _, fn := range tc.res.TopFunctions {
				if fn.Self > 0 {
					self[fn.Name] = fn.Self
				}
			}
			want := map[string]int64{"f199": 100 * tc.times, "other": 50 * tc.times, "short": tc.times}
			if !reflect.DeepEqual(self, want) {
				t.Errorf("depth %d, %s: self times are %v, want %v", depth, what, self, want)
			}
			if tc.res.MaxDepth > clampFlameDepth(depth) || tc.res.TotalValue != 151*tc.times {
				t.Errorf("depth %d, %s: got depth %d and total %d", depth, what, tc.res.MaxDepth, tc.res.TotalValue)
			}
			if !slices.ContainsFunc(tc.res.Nodes, func(n FlameNode) bool { return n.Name == "[truncated]" }) {
				t.Errorf("depth %d, %s: the truncation is not visible", depth, what)
			}
		}
	}
}

// What does not fit in the tree must not count as the self time of a function that has none.
func TestFullFlamegraphShowsWhatIsLeftOut(t *testing.T) {
	full := newFlameArena(64)
	for i := range maxFlameNodes + 100 {
		full.addStack("main;caller;leaf"+strconv.Itoa(i), 1, 1)
	}
	full.addStack("other;x;y", 5, 1)
	peer := newFlameArena(64)
	peer.addStack("main;caller;new", 10, 1)
	peer.addStack("main;caller;new;deeper", 20, 1)
	peer.addStack("elsewhere", 40, 1)
	merged := newFlameArena(64)
	merged.mergeTree(full.nodes)
	merged.mergeTree(peer.nodes)
	for what, tc := range map[string]struct {
		arena *flameArena
		total int64
	}{"local": {full, maxFlameNodes + 105}, "merged": {merged, maxFlameNodes + 175}} {
		var self, truncated int64
		for _, n := range tc.arena.nodes {
			self += n.Self
			children := int64(0)
			for _, id := range n.Children {
				children += tc.arena.nodes[id].Total
			}
			if n.Total != n.Self+children {
				t.Errorf("%s: %s has total %d, self %d and children of %d", what, n.Name, n.Total, n.Self, children)
			}
			if n.Name == "[truncated]" {
				truncated += n.Self
			} else if len(n.Children) > 0 && n.Self != 0 {
				t.Errorf("%s: %s has a self time of %d, want none", what, n.Name, n.Self)
			}
		}
		if self != tc.total || truncated == 0 {
			t.Errorf("%s: self times add up to %d, %d of it truncated, want %d", what, self, truncated, tc.total)
		}
	}
}

func TestProfileTypesComeFromTheCatalog(t *testing.T) {
	dir := t.TempDir()
	st, eng := newProfileEngine(t, dir, config.StorageConfig{Compaction: true, Retention: time.Hour})
	want := func(eng *Engine, when string, want ...ProfileTypeMeta) {
		t.Helper()
		got, err := eng.ListProfileTypes(storage.ProfileFilter{})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) || (len(got) > 0 && !reflect.DeepEqual(got, want)) {
			t.Errorf("%s: got %+v, want %+v", when, got, want)
		}
	}
	const segments = 8 // enough to compact them
	for range segments {
		st.AppendProfiles([]model.ProfileSample{
			sample("a", "cpu", "nanoseconds", "main", 1),
			sample("b", "cpu", "nanoseconds", "main", 1),
			sample("a", "cpu", "count", "main", 1),
		})
		if _, err := st.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	st.AppendProfiles([]model.ProfileSample{sample("c", "cpu", "nanoseconds", "main", 1)})
	ns := ProfileTypeMeta{ProfileType: "cpu", Unit: "nanoseconds", Services: []string{"a", "b", "c"}, SampleRows: 2*segments + 1}
	count := ProfileTypeMeta{ProfileType: "cpu", Unit: "count", Services: []string{"a"}, SampleRows: segments}
	want(eng, "segments and buffer", ns, count)

	st.Maintain(time.Now())
	if n := st.Stats().SegmentCount; n != 1 {
		t.Fatalf("%d segments after compaction", n)
	}
	want(eng, "after compaction", ns, count)

	if _, err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, eng = newProfileEngine(t, dir, config.StorageConfig{Retention: time.Hour})
	want(eng, "after a restart", ns, count)

	// Without the files, only the catalog can tell.
	files, err := filepath.Glob(filepath.Join(dir, "profiles", "*", "*.parquet"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no segments found: %v", err)
	}
	for _, file := range files {
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
	}
	want(eng, "without reading segments", ns, count)

	st.Maintain(time.Now().Add(2 * time.Hour))
	want(eng, "after the retention")
}

func TestProfileTypesAreFiltered(t *testing.T) {
	st, eng := newProfileEngine(t, t.TempDir(), config.StorageConfig{})
	traced := sample("a", "inuse_space", "bytes", "main;alloc", 1)
	traced.TraceID = "t1"
	st.AppendProfiles([]model.ProfileSample{traced})
	if _, err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	st.AppendProfiles([]model.ProfileSample{sample("b", "cpu", "nanoseconds", "main", 1)})
	for what, tc := range map[string]struct {
		filter storage.ProfileFilter
		want   string
	}{
		"nothing": {storage.ProfileFilter{}, "cpu inuse_space"},
		"trace":   {storage.ProfileFilter{TraceID: "t1"}, "inuse_space"},
		"text":    {storage.ProfileFilter{Text: "ALLOC"}, "inuse_space"},
		"service": {storage.ProfileFilter{Service: "b"}, "cpu"},
		"time":    {storage.ProfileFilter{StartNs: 101}, ""},
	} {
		got, err := eng.ListProfileTypes(tc.filter)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, m := range got {
			names = append(names, m.ProfileType)
		}
		if strings.Join(names, " ") != tc.want {
			t.Errorf("filtered by %s: got %v, want %s", what, names, tc.want)
		}
	}
}
