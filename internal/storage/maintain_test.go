package storage

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
)

func openStore(t *testing.T, dir string, cfg config.StorageConfig) *Store {
	t.Helper()
	cfg.FlushInterval = time.Hour
	if cfg.MaxBatchRows == 0 {
		cfg.MaxBatchRows = 1000
	}
	st, err := NewStore(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// crash returns a copy of the store's directory as a new process would find it.
func crash(t *testing.T, dir string) string {
	t.Helper()
	to := t.TempDir()
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.Name() == lockName {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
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

var testDay = time.Date(2024, 5, 6, 12, 0, 0, 0, time.UTC).UnixNano()

// addSegments writes n segments of one span and one metric each, for the traces t<from>...
func addSegments(t *testing.T, st *Store, from, n int) {
	t.Helper()
	for i := from; i < from+n; i++ {
		ts := testDay + int64(i)
		st.AppendSpans([]model.Span{{TraceID: fmt.Sprintf("t%d", i), SpanID: "s", ServiceName: "svc", StartTimeUnixNano: ts, EndTimeUnixNano: ts}})
		st.AppendMetrics([]model.MetricPoint{{Name: "m", ServiceName: "svc", TimestampUnixNano: ts, Value: float64(i)}})
		if _, _, err := st.FlushNow(); err != nil {
			t.Fatal(err)
		}
	}
}

func traceIDs(t *testing.T, st *Store) []string {
	t.Helper()
	spans, err := st.QuerySpans(SpanFilter{})
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, sp := range spans {
		out = append(out, sp.TraceID)
	}
	sort.Strings(out)
	return out
}

func parquetFiles(t *testing.T, dir string) (files []string) {
	t.Helper()
	for _, pattern := range []string{"*.parquet", "*.tmp"} {
		got, err := filepath.Glob(filepath.Join(dir, "*", "*", pattern))
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, got...)
	}
	return files
}

func TestTraceLookupsReadOnlyTheSegmentsOfTheTrace(t *testing.T) {
	dir := t.TempDir()
	st := openStore(t, dir, config.StorageConfig{})
	addSegments(t, st, 0, 20)

	check := func(st *Store) {
		t.Helper()
		// A filter may match a segment without the trace, but rarely.
		read := 0
		for i := range 20 {
			q := segmentQuery{kind: "traces", traceID: fmt.Sprintf("t%d", i)}
			segs, release := st.catalog.acquire(q.matches)
			release()
			read += len(segs)
			if spans, _ := st.QuerySpans(SpanFilter{TraceID: q.traceID}); len(spans) != 1 {
				t.Errorf("%s: found %d spans", q.traceID, len(spans))
			}
		}
		if read > 30 {
			t.Errorf("20 lookups in 20 segments read %d of them", read)
		}
		ids := map[string]struct{}{"t3": {}, "t7": {}}
		if spans, _ := st.QuerySpans(SpanFilter{TraceIDs: ids}); len(spans) != 2 {
			t.Errorf("two traces: found %d spans", len(spans))
		}
	}
	check(st)
	check(openStore(t, crash(t, dir), config.StorageConfig{})) // the index is rebuilt
}

func TestTraceFilterHasNoFalseNegatives(t *testing.T) {
	ids := make(map[string]struct{})
	for range 5000 {
		ids[fmt.Sprintf("%016x%016x", rand.Uint64(), rand.Uint64())] = struct{}{}
	}
	f := newTraceFilter(ids)
	for id := range ids {
		if !f.mayContain(id) {
			t.Fatalf("%s is missing", id)
		}
	}
	wrong := 0
	for range 10000 {
		if f.mayContain(fmt.Sprintf("%016x%016x", rand.Uint64(), rand.Uint64())) {
			wrong++
		}
	}
	if wrong > 300 {
		t.Errorf("%d of 10000 unknown traces match", wrong)
	}
}

func TestNothingIsDeletedWithoutARetention(t *testing.T) {
	if r := config.DefaultConfig().Storage.Retention; r != 0 {
		t.Fatalf("retention is on by default: %v", r)
	}
	st := openStore(t, t.TempDir(), config.DefaultConfig().Storage)
	addSegments(t, st, 0, 3)
	st.Maintain(time.Now().AddDate(100, 0, 0))
	if got := traceIDs(t, st); len(got) != 3 {
		t.Errorf("left: %v", got)
	}
}

func TestRetentionCountsFromWhenDataWasWritten(t *testing.T) {
	dir := t.TempDir()
	st := openStore(t, dir, config.StorageConfig{Retention: time.Hour})
	addSegments(t, st, 0, 2) // the spans say 2024
	st.Maintain(time.Now().Add(59 * time.Minute))
	if got := traceIDs(t, st); len(got) != 2 {
		t.Fatalf("deleted too early, left: %v", got)
	}

	// Neither a copy's modification time nor a restart changes the age.
	st = openStore(t, crash(t, dir), config.StorageConfig{Retention: time.Hour})
	st.Maintain(time.Now().Add(61 * time.Minute))
	if got := traceIDs(t, st); len(got) != 0 {
		t.Errorf("left: %v", got)
	}
	if files := parquetFiles(t, st.dataDir); len(files) != 0 {
		t.Errorf("files left: %v", files)
	}
	if n := st.Stats().SegmentsExpired; n != 4 {
		t.Errorf("counted %d", n)
	}
}

func TestSegmentsAreKeptWhileTheyAreRead(t *testing.T) {
	st := openStore(t, t.TempDir(), config.StorageConfig{Retention: time.Hour})
	addSegments(t, st, 0, 1)
	rel := st.catalog.snapshot("traces")[0].RelPath
	path, release, err := st.AcquireSegment(rel)
	if err != nil {
		t.Fatal(err)
	}
	later := time.Now().Add(2 * time.Hour)
	st.Maintain(later)
	if spans, err := ReadParquetSpans(path, st.alloc); err != nil || len(spans) != 1 {
		t.Fatalf("the reader lost its file: %d spans, %v", len(spans), err)
	}
	if _, _, err := st.AcquireSegment(rel); err == nil {
		t.Error("a new reader got the deleted segment")
	}
	release()
	release() // must not count twice
	st.Maintain(later)
	if files := parquetFiles(t, st.dataDir); len(files) != 0 {
		t.Errorf("files left: %v", files)
	}
}

func TestOnlySegmentsCanBeDownloaded(t *testing.T) {
	st := openStore(t, t.TempDir(), config.StorageConfig{})
	if err := os.WriteFile(filepath.Join(st.dataDir, "secret"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "secret", "../x", lockName} {
		if _, _, err := st.AcquireSegment(name); err == nil {
			t.Errorf("%q was found", name)
		}
	}
}

func TestCompactionKeepsAllRows(t *testing.T) {
	dir := t.TempDir()
	st := openStore(t, dir, config.StorageConfig{Compaction: true})
	addSegments(t, st, 0, compactionFanIn-1)
	st.Maintain(time.Now())
	if n := st.Stats().SegmentCount; n != 2*(compactionFanIn-1) {
		t.Fatalf("too few segments were merged, %d left", n)
	}
	addSegments(t, st, compactionFanIn-1, 5)
	want := traceIDs(t, st)
	created := st.catalog.snapshot("traces")[len(want)-1].CreatedAt
	st.Maintain(time.Now())

	check := func(st *Store) {
		t.Helper()
		stats := st.Stats()
		if stats.SegmentCount != 2 || len(parquetFiles(t, st.dataDir)) != 2 {
			t.Errorf("%d segments, files %v", stats.SegmentCount, parquetFiles(t, st.dataDir))
		}
		if got := traceIDs(t, st); !reflect.DeepEqual(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
		if pts, _ := st.QueryMetrics(MetricFilter{Name: "m"}); len(pts) != len(want) {
			t.Errorf("%d metric points", len(pts))
		}
		if spans, _ := st.QuerySpans(SpanFilter{TraceID: "t2"}); len(spans) != 1 {
			t.Errorf("lookup found %d spans", len(spans))
		}
		if got := st.catalog.snapshot("traces")[0].CreatedAt; !got.Equal(created) {
			t.Errorf("compaction changed the age: %v, want %v", got, created)
		}
	}
	check(st)
	check(openStore(t, crash(t, dir), config.StorageConfig{}))
}

// A crash can leave the sources next to the merged segment, or an unfinished merged file.
func TestCrashDuringCompaction(t *testing.T) {
	dir := t.TempDir()
	st := openStore(t, dir, config.StorageConfig{Compaction: true})
	addSegments(t, st, 0, compactionFanIn)
	want := traceIDs(t, st)
	before := crash(t, dir)
	st.Maintain(time.Now())
	after := crash(t, dir)

	for _, path := range parquetFiles(t, before) {
		rel, _ := filepath.Rel(before, path)
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(after, rel), data, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(before, rel+tmpSuffix), data[:len(data)/2], 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, tc := range map[string]struct {
		dir   string
		files int
	}{"sources left": {after, 2}, "unfinished": {before, 2 * compactionFanIn}} {
		st := openStore(t, tc.dir, config.StorageConfig{})
		if got := traceIDs(t, st); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %v, want %v", name, got, want)
		}
		if files := parquetFiles(t, tc.dir); len(files) != tc.files {
			t.Errorf("%s: files %v", name, files)
		}
	}
}

func TestQueriesDuringCompactionSeeEveryRowOnce(t *testing.T) {
	st := openStore(t, t.TempDir(), config.StorageConfig{Compaction: true})
	addSegments(t, st, 0, 3*compactionFanIn)
	done := make(chan struct{})
	go func() {
		defer close(done)
		st.Maintain(time.Now())
	}()
	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
		}
		if got := traceIDs(t, st); len(got) != 3*compactionFanIn {
			t.Fatalf("saw %d rows", len(got))
		}
	}
	if st.Stats().SegmentsCompacted == 0 {
		t.Error("nothing was compacted")
	}
}

// Files of earlier versions have no metadata of ours, and CreatedAt comes from their name.
func TestSegmentsOfEarlierVersionsAreUsed(t *testing.T) {
	dir := t.TempDir()
	created := time.Now().Add(-10 * time.Hour).Truncate(time.Millisecond)
	for i := range compactionFanIn {
		rec := BuildSpansRecord(memory.DefaultAllocator, []model.Span{{TraceID: fmt.Sprintf("t%d", i), SpanID: "s", StartTimeUnixNano: testDay, EndTimeUnixNano: testDay}})
		path := filepath.Join(dir, "traces", "2024-05-06", fmt.Sprintf("part-%d-%d.parquet", created.UnixMilli(), i+1))
		if _, err := WriteParquet(path, rec, "snappy", nil); err != nil {
			t.Fatal(err)
		}
		rec.Release()
	}
	st := openStore(t, dir, config.StorageConfig{Compaction: true, Retention: 24 * time.Hour})
	if got := st.catalog.snapshot("traces")[0].CreatedAt; !got.Equal(created) {
		t.Errorf("created at %v, want %v", got, created)
	}
	st.Maintain(time.Now())
	if got := traceIDs(t, st); len(got) != compactionFanIn || st.Stats().SegmentCount != 1 {
		t.Errorf("traces %v in %d segments", got, st.Stats().SegmentCount)
	}
	st.Maintain(time.Now().Add(15 * time.Hour))
	if got := traceIDs(t, st); len(got) != 0 {
		t.Errorf("left after the retention: %v", got)
	}
}

func TestDataDirIsUsedByOneStoreOnly(t *testing.T) {
	dir := t.TempDir()
	st := openStore(t, dir, config.StorageConfig{})
	if second, err := NewStore(dir, config.StorageConfig{}); err == nil {
		_ = second.Close()
		t.Fatal("a second store opened the directory")
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := openStore(t, dir, config.StorageConfig{}).Close(); err != nil {
		t.Fatal(err)
	}
}

func TestRowRanges(t *testing.T) {
	set := newRowRanges([]uint64{9, 0, 5, 4, 1 << 60, 6})
	if want := (rowRanges{{4, 6}, {9, 9}, {1 << 60, 1 << 60}}); !reflect.DeepEqual(set, want) {
		t.Fatalf("got %v", set)
	}
	decoded, err := decodeRowRanges(set.encode())
	if err != nil || !reflect.DeepEqual(decoded, set) {
		t.Errorf("decoded %v, %v", decoded, err)
	}
	for row, want := range map[uint64]bool{0: false, 3: false, 4: true, 6: true, 7: false, 9: true, 10: false, 1 << 60: true} {
		if set.contains(row) != want {
			t.Errorf("contains(%d) = %v", row, !want)
		}
	}
	if got := mergeRanges(set, newRowRanges([]uint64{7, 8})); !reflect.DeepEqual(got, rowRanges{{4, 9}, {1 << 60, 1 << 60}}) {
		t.Errorf("merged %v", got)
	}
}
