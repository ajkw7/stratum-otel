package ingest

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/sampler"
	"github.com/stratum-otel/collector/internal/storage"
)

// node is a collector without its servers.
type node struct {
	dir   string
	store *storage.Store
	eng   *sampler.Engine
	wal   *WAL
}

func startNode(t *testing.T, dir string, opts WALOptions, samplerCfg config.SamplerConfig) *node {
	t.Helper()
	if opts.MaxBytes == 0 {
		opts.MaxBytes = 64 << 20
	}
	store, err := storage.NewStore(dir, config.StorageConfig{FlushInterval: time.Hour, MaxBatchRows: 1000, Compaction: true})
	if err != nil {
		t.Fatal(err)
	}
	samplerCfg.DecisionWait = time.Hour
	n := &node{dir: dir, store: store, eng: sampler.NewEngine(samplerCfg, store.AppendSpans)}
	if n.wal, err = OpenWAL(filepath.Join(dir, "wal"), opts); err != nil {
		t.Fatal(err)
	}
	store.SetWAL(n.wal)
	n.eng.OnDrop(func(spans []model.Span) { storage.Settle(n.wal, spans) })
	if err := Recover(n.wal, store, n.eng, 1<<30); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = store.Close()
		n.wal.Close()
	})
	return n
}

var keepAll = config.SamplerConfig{ProbabilisticRate: 1}

// crash returns the directory as a new process would find it if this one had died now.
func (n *node) crash(t *testing.T) string {
	t.Helper()
	to := t.TempDir()
	err := filepath.WalkDir(n.dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || filepath.Ext(path) == ".lock" {
			return err
		}
		rel, _ := filepath.Rel(n.dir, path)
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(to, rel), 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, rel), data, 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
	return to
}

func (n *node) sendSpan(trace, span string, attrs ...string) {
	now := time.Now().UnixNano()
	sp := model.Span{TraceID: trace, SpanID: span, ServiceName: "svc", StartTimeUnixNano: now, EndTimeUnixNano: now, StatusCode: "OK"}
	for i := 0; i < len(attrs); i += 2 {
		sp.SpanAttrs = map[string]string{attrs[i]: attrs[i+1]}
	}
	spans := []model.Span{sp}
	n.wal.LogSpans(spans)
	n.eng.Ingest(spans)
}

func (n *node) sendMetric(value float64) {
	points := []model.MetricPoint{{Name: "m", TimestampUnixNano: time.Now().UnixNano(), Value: value}}
	n.wal.LogMetrics(points)
	n.store.AppendMetrics(points)
}

func (n *node) sendLog(time int64) {
	records := []model.LogRecord{{TimestampUnixNano: time, Body: "b"}}
	n.wal.LogRecords(records)
	n.store.AppendLogs(records)
}

func (n *node) flush(t *testing.T) {
	t.Helper()
	if _, _, err := n.store.FlushNow(); err != nil {
		t.Fatal(err)
	}
}

// expect checks that the node has exactly the given spans, and metric points of values 0 to
// metrics-1, each once.
func (n *node) expect(t *testing.T, spans []string, metrics int) {
	t.Helper()
	n.eng.FlushAll()
	got, _ := n.store.QuerySpans(storage.SpanFilter{})
	count := make(map[string]int)
	for _, sp := range got {
		count[sp.SpanID]++
	}
	for _, id := range spans {
		if count[id] != 1 {
			t.Errorf("span %s is there %d times", id, count[id])
		}
	}
	if len(got) != len(spans) {
		t.Errorf("%d spans, want %d", len(got), len(spans))
	}
	points, _ := n.store.QueryMetrics(storage.MetricFilter{})
	seen := make(map[float64]int)
	for _, p := range points {
		seen[p.Value]++
	}
	for v := range metrics {
		if seen[float64(v)] != 1 {
			t.Errorf("metric point %d is there %d times", v, seen[float64(v)])
		}
	}
	if len(points) != metrics {
		t.Errorf("%d metric points, want %d", len(points), metrics)
	}
}

func walFiles(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "wal", "*"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestRowsInMemorySurviveACrash(t *testing.T) {
	n := startNode(t, t.TempDir(), WALOptions{}, keepAll)
	n.sendSpan("a", "a1")
	n.eng.FlushAll()
	n.flush(t) // a1 is in a segment
	n.sendMetric(0)
	n.sendSpan("b", "b1")
	n.eng.FlushAll() // b1 is in the store's buffer
	n.sendSpan("c", "c1")
	n.sendMetric(1)

	want := []string{"a1", "b1", "c1"}
	second := startNode(t, n.crash(t), WALOptions{}, keepAll)
	second.expect(t, want, 2)

	// Another crash during or after the recovery changes nothing.
	third := startNode(t, second.crash(t), WALOptions{}, keepAll)
	third.expect(t, want, 2)
	third.flush(t)
	startNode(t, third.crash(t), WALOptions{}, keepAll).expect(t, want, 2)
}

func TestCleanShutdownLeavesAnEmptyLog(t *testing.T) {
	n := startNode(t, t.TempDir(), WALOptions{}, config.SamplerConfig{ErrorPolicy: true})
	n.sendSpan("kept", "1", "error", "true")
	n.sendSpan("dropped", "2")
	n.sendSpan("", "3")
	n.sendMetric(0)
	n.eng.FlushAll()
	n.sendSpan("dropped", "4") // late
	if err := n.store.Close(); err != nil {
		t.Fatal(err)
	}
	n.wal.Close()
	if files := walFiles(t, n.dir); len(files) != 0 {
		t.Errorf("left: %v", files)
	}
	startNode(t, n.dir, WALOptions{}, keepAll).expect(t, []string{"1"}, 1)
}

func TestIncompleteEndOfTheLogIsIgnored(t *testing.T) {
	n := startNode(t, t.TempDir(), WALOptions{}, keepAll)
	n.sendSpan("a", "a1")
	n.sendMetric(0)
	complete := n.wal.Stats().Bytes
	n.sendMetric(1)
	image := n.crash(t)
	path := walFiles(t, image)[0]
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	start := func(name string, content []byte, spans []string, metrics int) {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, "wal"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "wal", filepath.Base(path)), content, 0o600); err != nil {
				t.Fatal(err)
			}
			n := startNode(t, dir, WALOptions{}, keepAll)
			n.expect(t, spans, metrics)
			n.sendMetric(float64(metrics)) // the log goes on
			startNode(t, n.crash(t), WALOptions{}, keepAll).expect(t, spans, metrics+1)
		})
	}
	for size := int(complete); size < len(data); size += 41 {
		start(fmt.Sprintf("cut at %d", size), data[:size], []string{"a1"}, 1)
	}
	start("no header", data[:3], nil, 0)
	start("zeros only", make([]byte, 4096), nil, 0)
	start("zeros after", append(append([]byte(nil), data...), make([]byte, 4096)...), []string{"a1"}, 2)
	flipped := append([]byte(nil), data...)
	flipped[len(flipped)-1] ^= 1
	start("flipped bit", flipped, []string{"a1"}, 1)
}

func TestForeignLogIsNotDeleted(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "00000000000000000001.wal")
	if err := os.WriteFile(path, []byte("SOTWAL9\nsomething"), 0o600); err != nil {
		t.Fatal(err)
	}
	w, err := OpenWAL(dir, WALOptions{MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Replay(func(uint64) bool { return false }, 0, walSink{}); err == nil {
		t.Error("replaying it did not fail")
	}
	if _, err := os.Stat(path); err != nil {
		t.Error(err)
	}
}

func TestCompactedRowsAreNotReplayed(t *testing.T) {
	n := startNode(t, t.TempDir(), WALOptions{}, keepAll)
	var want []string
	for i := range 10 {
		n.sendSpan(fmt.Sprint("t", i), fmt.Sprint(i))
		n.sendMetric(float64(i))
		n.eng.FlushAll()
		n.flush(t)
		want = append(want, fmt.Sprint(i))
	}
	n.sendSpan("open", "open") // keeps the log file
	n.store.Maintain(time.Now())
	if n.store.Stats().SegmentsCompacted == 0 {
		t.Fatal("nothing was compacted")
	}
	startNode(t, n.crash(t), WALOptions{}, keepAll).expect(t, append(want, "open"), 10)
}

func TestLateSpansFollowTheirTraceAfterACrash(t *testing.T) {
	onlyErrors := config.SamplerConfig{ErrorPolicy: true}
	n := startNode(t, t.TempDir(), WALOptions{}, onlyErrors)
	n.sendSpan("t", "first", "error", "true")
	n.eng.FlushAll()
	n.flush(t)
	n.sendSpan("t", "late")
	n.sendSpan("other", "dropped")
	second := startNode(t, n.crash(t), WALOptions{}, onlyErrors)
	second.expect(t, []string{"first", "late"}, 0)
	spans, _ := second.store.QuerySpans(storage.SpanFilter{TraceID: "t"})
	for _, sp := range spans {
		if sp.SamplingPolicy != "error" {
			t.Errorf("%s has policy %q", sp.SpanID, sp.SamplingPolicy)
		}
	}
}

func TestLogSizeIsBounded(t *testing.T) {
	pressed := make(chan struct{}, 1)
	opts := WALOptions{MaxBytes: 64 << 10, SyncInterval: -1, Flush: func() {
		select {
		case pressed <- struct{}{}:
		default:
		}
	}}
	n := startNode(t, t.TempDir(), opts, keepAll)
	sent := 0
	for ; n.wal.Stats().RowsUnlogged == 0; sent++ {
		if sent > 10000 {
			t.Fatal("the log grows without bound")
		}
		n.sendMetric(float64(sent))
	}
	if b := n.wal.Stats().Bytes; b > opts.MaxBytes {
		t.Errorf("%d bytes", b)
	}
	select {
	case <-pressed:
	case <-time.After(10 * time.Second):
		t.Error("no flush was asked for")
	}
	n.expect(t, nil, sent) // accepted all the same

	n.flush(t)
	n.wal.mu.Lock()
	n.wal.finishActive()
	n.wal.deleteSettled()
	n.wal.mu.Unlock()
	if s := n.wal.Stats(); s.Files != 0 || s.Bytes != 0 {
		t.Errorf("after the rows were written: %+v", s)
	}
	n.sendMetric(float64(sent))
	startNode(t, n.crash(t), opts, keepAll).expect(t, nil, sent+1)
}

func TestFailingLogDoesNotStopIngestion(t *testing.T) {
	n := startNode(t, t.TempDir(), WALOptions{}, keepAll)
	n.sendMetric(0)
	n.wal.mu.Lock()
	_ = n.wal.active().file.Close() // makes writes fail
	n.wal.mu.Unlock()
	n.sendMetric(1)
	n.sendMetric(2) // within the retry delay
	if s := n.wal.Stats(); s.WriteErrors == 0 || s.RowsUnlogged != 2 {
		t.Errorf("%+v", s)
	}
	n.wal.mu.Lock()
	n.wal.retryAt = time.Time{}
	n.wal.mu.Unlock()
	n.expect(t, nil, 3)
	n.sendMetric(3)
	if s := n.wal.Stats(); s.RowsUnlogged != 2 || s.Files != 2 {
		t.Errorf("after the retry: %+v", s)
	}
}

func TestSyncPolicies(t *testing.T) {
	synced := func(n *node) bool {
		n.wal.syncMu.Lock()
		defer n.wal.syncMu.Unlock()
		n.wal.mu.Lock()
		defer n.wal.mu.Unlock()
		return n.wal.synced == n.wal.written
	}
	always := startNode(t, t.TempDir(), WALOptions{SyncInterval: 0}, keepAll)
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			always.sendMetric(float64(i))
		}()
	}
	wg.Wait()
	if !synced(always) {
		t.Error("always: a request returned before its data was synced")
	}

	interval := startNode(t, t.TempDir(), WALOptions{SyncInterval: 5 * time.Millisecond}, keepAll)
	interval.sendMetric(0)
	for deadline := time.Now().Add(10 * time.Second); !synced(interval); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("interval: never synced")
		}
	}

	none := startNode(t, t.TempDir(), WALOptions{SyncInterval: -1}, keepAll)
	none.sendMetric(0)
	if synced(none) {
		t.Error("none: synced")
	}
	startNode(t, none.crash(t), WALOptions{}, keepAll).expect(t, nil, 1)
}

func TestDisabledLogIsStillRecovered(t *testing.T) {
	n := startNode(t, t.TempDir(), WALOptions{}, keepAll)
	n.sendMetric(0)
	second := startNode(t, n.crash(t), WALOptions{ReplayOnly: true}, keepAll)
	second.expect(t, nil, 1)
	second.flush(t)
	second.sendMetric(1)
	if files := walFiles(t, second.dir); len(files) != 0 {
		t.Errorf("left: %v", files)
	}
	startNode(t, t.TempDir(), WALOptions{ReplayOnly: true}, keepAll).expect(t, nil, 0)
}

func TestValuesSurviveTheLog(t *testing.T) {
	n := startNode(t, t.TempDir(), WALOptions{}, keepAll)
	n.sendMetric(math.NaN())
	n.sendMetric(math.Inf(1))
	points, _ := startNode(t, n.crash(t), WALOptions{}, keepAll).store.QueryMetrics(storage.MetricFilter{})
	if len(points) != 2 || !math.IsNaN(points[0].Value) || !math.IsInf(points[1].Value, 1) {
		t.Errorf("got %+v", points)
	}
}

// Whatever happens between and during crashes, each accepted row must be there once.
func TestRandomCrashes(t *testing.T) {
	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	rnd := rand.New(rand.NewSource(seed))
	n := startNode(t, t.TempDir(), WALOptions{SyncInterval: -1}, keepAll)
	var spans []string
	metrics, logs := 0, 0
	for step := range 200 {
		switch r := rnd.Intn(100); {
		case r < 45:
			id := fmt.Sprint("s", len(spans))
			n.sendSpan(fmt.Sprint("t", rnd.Intn(len(spans)/3+1)), id)
			spans = append(spans, id)
		case r < 60:
			n.sendMetric(float64(metrics))
			metrics++
		case r < 75:
			logs++
			n.sendLog(int64(logs))
		case r < 82:
			n.eng.FlushAll()
		case r < 90:
			n.flush(t)
		case r < 93:
			n.store.Maintain(time.Now())
		case r < 96:
			n.wal.mu.Lock()
			n.wal.finishActive()
			n.wal.mu.Unlock()
		default:
			n = startNode(t, n.crash(t), WALOptions{SyncInterval: -1}, keepAll)
		}
		if t.Failed() {
			t.Fatalf("failed at step %d", step)
		}
	}
	last := startNode(t, n.crash(t), WALOptions{}, keepAll)
	last.expect(t, spans, metrics)
	records, _ := last.store.QueryLogs(storage.LogFilter{})
	times := make(map[int64]bool)
	for _, r := range records {
		times[r.TimestampUnixNano] = true
	}
	if len(records) != logs || len(times) != logs {
		t.Errorf("%d log records, %d different ones, want %d", len(records), len(times), logs)
	}
}
