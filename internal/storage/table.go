package storage

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/stratum-otel/collector/internal/model"
)

// row is implemented by all stored telemetry.
type row interface {
	ApproxBytes() int64
	LogRow() uint64 // its number in the write-ahead log, zero if it is not in there
}

// table describes how one kind of telemetry is stored.
type table[T row] struct {
	kind     string // one of segmentKinds
	rowName  string // for log messages
	build    func(memory.Allocator, []T) arrow.RecordBatch
	read     func(string, memory.Allocator) ([]T, error)
	describe func([]T) *segment // fills in what depends on the rows, of which there is at least one
}

var (
	spanTable = table[model.Span]{
		kind: "traces", rowName: "span", build: BuildSpansRecord, read: ReadParquetSpans, describe: describeSpans,
	}
	metricTable = table[model.MetricPoint]{
		kind: "metrics", rowName: "metric", build: BuildMetricsRecord, read: ReadParquetMetrics, describe: describeMetrics,
	}
)

// timeSpan collects the time range of a segment.
type timeSpan struct{ min, max int64 }

func (t *timeSpan) add(first bool, start, end int64) {
	if first || start < t.min {
		t.min = start
	}
	if first || end > t.max {
		t.max = end
	}
}

func describeSpans(spans []model.Span) *segment {
	var times timeSpan
	services, traces := make(map[string]struct{}), make(map[string]struct{})
	for i, sp := range spans {
		times.add(i == 0, sp.StartTimeUnixNano, sp.EndTimeUnixNano)
		services[sp.ServiceName] = struct{}{}
		traces[sp.TraceID] = struct{}{}
	}
	return &segment{
		SegmentMeta: SegmentMeta{MinTimeNs: times.min, MaxTimeNs: times.max, Services: sortedKeys(services)},
		traces:      newTraceFilter(traces),
	}
}

func describeMetrics(points []model.MetricPoint) *segment {
	var times timeSpan
	services, names := make(map[string]struct{}), make(map[string]struct{})
	for i, p := range points {
		times.add(i == 0, p.TimestampUnixNano, p.TimestampUnixNano)
		services[p.ServiceName] = struct{}{}
		names[p.Name] = struct{}{}
	}
	return &segment{SegmentMeta: SegmentMeta{
		MinTimeNs: times.min, MaxTimeNs: times.max, Services: sortedKeys(services), MetricNames: sortedKeys(names),
	}}
}

// writeSegment writes rows to a new file and returns its description, which is not in the catalog
// yet. seg.CreatedAt, replaces and walRows are those of the result. path must not exist.
func writeSegment[T row](s *Store, t table[T], path string, rows []T, createdAt time.Time, walRows rowRanges, replaces []string) (*segment, error) {
	rec := t.build(s.alloc, rows)
	defer rec.Release()
	size, err := WriteParquet(path, rec, s.cfg.Compression, segmentFileInfo{walRows: walRows, replaces: replaces}.encode())
	if err != nil {
		return nil, err
	}
	seg := t.describe(rows)
	rel, _ := filepath.Rel(s.dataDir, path)
	seg.Kind, seg.Path, seg.RelPath = t.kind, path, filepath.ToSlash(rel)
	seg.RowCount, seg.SizeBytes, seg.CreatedAt = int64(len(rows)), size, createdAt.UTC()
	seg.walRows, seg.replaces = walRows, replaces
	return seg, nil
}

// loadSegment describes an existing file from its content.
func loadSegment[T row](s *Store, t table[T], path string) (*segment, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	rows, err := t.read(path, s.alloc)
	if err != nil {
		return nil, err
	}
	fileInfo, err := readSegmentFileInfo(path)
	if err != nil {
		return nil, err
	}
	seg := &segment{}
	if len(rows) > 0 {
		seg = t.describe(rows)
	}
	seg.RowCount, seg.SizeBytes = int64(len(rows)), info.Size()
	seg.CreatedAt = segmentCreationTime(filepath.Base(path), info.ModTime()).UTC()
	seg.walRows, seg.replaces = fileInfo.walRows, fileInfo.replaces
	return seg, nil
}

// buffer holds the newest rows of a table until they are written to a segment.
type buffer[T row] struct {
	table[T]
	store *Store
	rows  []T // guarded by store.mu
	// flushing holds the batches being written to a segment. Every row is in exactly one of rows,
	// flushing and the catalog, and moves between them with store.mu held for writing.
	flushing [][]T
	dropped  atomic.Uint64
}

// append adds rows and triggers a flush if MaxBatchRows is reached.
func (b *buffer[T]) append(rows []T) {
	if len(rows) == 0 {
		return
	}
	s := b.store
	s.bufferedBytes.Add(model.ApproxBytes(rows))
	var toFlush []T
	s.mu.Lock()
	b.rows = append(b.rows, rows...)
	if len(b.rows) >= s.cfg.MaxBatchRows && !time.Now().Before(s.retryAt) {
		toFlush = b.takeRows()
	}
	dropped := b.trimOldest()
	s.mu.Unlock()
	b.settle(dropped)

	if len(toFlush) > 0 {
		_ = b.write(toFlush)
	}
}

// flush writes the buffered rows to a segment and returns their number.
func (b *buffer[T]) flush() (int, error) {
	b.store.mu.Lock()
	rows := b.takeRows()
	b.store.mu.Unlock()
	if len(rows) == 0 {
		return 0, nil
	}
	if err := b.write(rows); err != nil {
		return 0, err
	}
	return len(rows), nil
}

// takeRows moves the buffered rows to flushing and returns them for write. It must be called with
// store.mu held.
func (b *buffer[T]) takeRows() []T {
	rows := b.rows
	b.rows = nil
	if len(rows) > 0 {
		b.flushing = append(b.flushing, rows)
	}
	return rows
}

// endFlush removes a batch from flushing. It must be called with store.mu held.
func (b *buffer[T]) endFlush(rows []T) {
	b.flushing = slices.DeleteFunc(b.flushing, func(batch []T) bool { return &batch[0] == &rows[0] })
}

// write writes rows from takeRows to a segment, or puts them back in front of the buffer if that fails.
func (b *buffer[T]) write(rows []T) error {
	s := b.store
	now := time.Now().Truncate(time.Millisecond) // what the file name keeps
	path := s.newSegmentPath(b.kind, b.describe(rows).MinTimeNs, fmt.Sprintf("part-%d", now.UnixMilli()))
	seg, err := writeSegment(s, b.table, path, rows, now, newRowRanges(logRows(rows)), nil)
	if err != nil {
		s.mu.Lock()
		s.flushErrors.Add(1)
		s.retryAt = time.Now().Add(flushRetryDelay)
		log.Printf("storage: writing %d %s rows failed, will retry: %v", len(rows), b.rowName, err)
		b.endFlush(rows)
		b.rows = append(rows, b.rows...)
		dropped := b.trimOldest()
		s.mu.Unlock()
		b.settle(dropped)
		return err
	}
	s.mu.Lock()
	b.endFlush(rows)
	s.catalog.add(seg)
	s.mu.Unlock()
	s.bufferedBytes.Add(-model.ApproxBytes(rows))
	b.settle(rows)
	return nil
}

// trimOldest takes the oldest rows above the buffer limit out and returns them. It must be called
// with store.mu held.
func (b *buffer[T]) trimOldest() []T {
	excess := len(b.rows) - maxBufferedBatches*b.store.cfg.MaxBatchRows
	if excess <= 0 {
		return nil
	}
	dropped := b.rows[:excess]
	total := b.dropped.Add(uint64(excess))
	b.store.bufferedBytes.Add(-model.ApproxBytes(dropped))
	log.Printf("storage: buffer full while writes fail, dropped %d oldest %s rows (%d in total)", excess, b.rowName, total)
	b.rows = append([]T(nil), b.rows[excess:]...)
	return dropped
}

// query returns the matching rows of the segments and the buffer.
func (b *buffer[T]) query(q segmentQuery, match func(T) bool) []T {
	q.kind = b.kind
	b.store.mu.RLock()
	segs, release := b.store.catalog.acquire(q.matches)
	inMemory := append(slices.Clone(b.flushing), b.rows)
	b.store.mu.RUnlock()
	defer release()
	var out []T
	for _, seg := range segs {
		rows, err := b.read(seg.Path, b.store.alloc)
		if err != nil {
			continue
		}
		for _, r := range rows {
			if match(r) {
				out = append(out, r)
			}
		}
	}

	for _, rows := range inMemory { // appending to the buffer does not change these
		for _, r := range rows {
			if match(r) {
				out = append(out, r)
			}
		}
	}
	return out
}

func (b *buffer[T]) settle(rows []T) {
	if b.store.wal != nil {
		Settle(b.store.wal, rows)
	}
}

// len returns the number of rows that are not in a segment. It must be called with store.mu held.
func (b *buffer[T]) len() int {
	n := len(b.rows)
	for _, rows := range b.flushing {
		n += len(rows)
	}
	return n
}

func logRows[T row](rows []T) []uint64 {
	out := make([]uint64, 0, len(rows))
	for _, r := range rows {
		if n := r.LogRow(); n != 0 {
			out = append(out, n)
		}
	}
	return out
}

// Settle tells wal that rows need no protection any more.
func Settle[T row](wal WriteAheadLog, rows []T) {
	if nums := logRows(rows); len(nums) > 0 {
		wal.Settle(nums)
	}
}
