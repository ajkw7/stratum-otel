package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
)

// SpanFilter specifies pushdown predicates for querying spans.
type SpanFilter struct {
	TraceID  string
	TraceIDs map[string]struct{} // when non-nil, only these traces
	Service  string
	StartNs  int64
	EndNs    int64
}

// MetricFilter specifies pushdown predicates for querying metric points.
type MetricFilter struct {
	Name    string
	Service string
	StartNs int64
	EndNs   int64
}

// StorageStats summarizes Arrow buffer state and persisted Parquet segments.
type StorageStats struct {
	DataDir             string        `json:"data_dir"`
	Compression         string        `json:"compression"`
	TraceRowsBuffered   int           `json:"trace_rows_buffered"`
	MetricRowsBuffered  int           `json:"metric_rows_buffered"`
	TraceRowsDisk       int64         `json:"trace_rows_disk"`
	MetricRowsDisk      int64         `json:"metric_rows_disk"`
	TotalDiskBytes      int64         `json:"total_disk_bytes"`
	SegmentCount        int           `json:"segment_count"`
	Segments            []SegmentMeta `json:"segments"`
	FlushErrors         uint64        `json:"flush_errors"`
	TraceRowsDropped    uint64        `json:"trace_rows_dropped"`
	MetricRowsDropped   uint64        `json:"metric_rows_dropped"`
	LogRowsBuffered     int           `json:"log_rows_buffered"`
	LogRowsDisk         int64         `json:"log_rows_disk"`
	LogRowsDropped      uint64        `json:"log_rows_dropped"`
	ProfileRowsBuffered int           `json:"profile_rows_buffered"`
	ProfileRowsDisk     int64         `json:"profile_rows_disk"`
	ProfileRowsDropped  uint64        `json:"profile_rows_dropped"`
	RetentionSeconds    int64         `json:"retention_seconds"` // 0 keeps everything
	SegmentsExpired     uint64        `json:"segments_expired"`
	SegmentsCompacted   uint64        `json:"segments_compacted"`
}

const (
	// maxBufferedBatches bounds, in multiples of MaxBatchRows, the rows kept while writes fail.
	maxBufferedBatches = 16
	// flushRetryDelay pauses size-triggered flushes after a failed write, so a broken disk is
	// not retried on every append. The periodic flush still retries.
	flushRetryDelay = 5 * time.Second
)

// WriteAheadLog holds accepted rows until they are settled, which means written to a segment or
// dropped.
type WriteAheadLog interface {
	Settle(rows []uint64)
	// OldestRow returns a number that is not above that of any row in the log.
	OldestRow() uint64
}

// lockName is the file in the data directory that keeps a second collector out.
const lockName = "collector.lock"

var errLocked = errors.New("in use by another collector")

// Store manages hot in-memory telemetry buffers backed by columnar Apache Arrow / Parquet files.
type Store struct {
	dataDir string
	cfg     config.StorageConfig
	alloc   memory.Allocator
	catalog *Catalog
	lock    io.Closer
	wal     WriteAheadLog

	mu       sync.RWMutex
	spans    buffer[model.Span]
	metrics  buffer[model.MetricPoint]
	logs     buffer[model.LogRecord]
	profiles buffer[model.ProfileSample]
	retryAt  time.Time // no size-triggered flush before this time

	bufferedBytes atomic.Int64 // of the rows in the buffers and those being written
	flushErrors   atomic.Uint64

	maintainMu        sync.Mutex
	segmentsExpired   atomic.Uint64
	segmentsCompacted atomic.Uint64

	seq       atomic.Uint64
	stopOnce  sync.Once
	closeOnce sync.Once
	stopCh    chan struct{}
	wg        sync.WaitGroup
}

// NewStore creates a Store rooted at dataDir and loads any existing Parquet segments into the
// catalog. No other Store may use dataDir until Close.
func NewStore(dataDir string, cfg config.StorageConfig) (*Store, error) {
	if dataDir == "" {
		dataDir = "./data"
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 15 * time.Second
	}
	if cfg.MaxBatchRows <= 0 {
		cfg.MaxBatchRows = 4096
	}
	if cfg.Compression == "" {
		cfg.Compression = "snappy"
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	lock, err := lockFile(filepath.Join(dataDir, lockName))
	if err != nil {
		return nil, fmt.Errorf("lock data dir %s: %w", dataDir, err)
	}

	s := &Store{
		dataDir: dataDir,
		cfg:     cfg,
		alloc:   memory.NewGoAllocator(),
		catalog: NewCatalog(dataDir),
		lock:    lock,
		stopCh:  make(chan struct{}),
	}
	s.spans = buffer[model.Span]{table: spanTable, store: s}
	s.metrics = buffer[model.MetricPoint]{table: metricTable, store: s}
	s.logs = buffer[model.LogRecord]{table: logTable, store: s}
	s.profiles = buffer[model.ProfileSample]{table: profileTable, store: s}

	if err := s.catalog.load(s.loadSegment); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("scan existing parquet segments: %w", err)
	}
	return s, nil
}

// SetWAL makes the store report rows it has written or dropped to wal. Call it before Start and
// before adding rows.
func (s *Store) SetWAL(wal WriteAheadLog) {
	s.wal = wal
}

// Start launches the periodic background Parquet flush and the maintenance of segments.
func (s *Store) Start() {
	s.every(s.cfg.FlushInterval, func() { _, _, _ = s.FlushNow() })
	if s.cfg.Retention > 0 || s.cfg.Compaction {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.Maintain(time.Now())
		}()
		s.every(maintenanceInterval, func() { s.Maintain(time.Now()) })
	}
}

func (s *Store) every(interval time.Duration, do func()) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopCh:
				return
			case <-ticker.C:
				do()
			}
		}
	}()
}

// Close stops background work and persists any remaining buffered rows to Parquet.
func (s *Store) Close() error {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
	s.wg.Wait()
	_, _, err := s.FlushNow()
	s.closeOnce.Do(func() { _ = s.lock.Close() })
	return err
}

// AppendSpans adds sampled spans to the hot buffer and triggers a flush if MaxBatchRows is reached.
func (s *Store) AppendSpans(spans []model.Span) {
	s.spans.append(spans)
}

// AppendMetrics adds metric points to the hot buffer and triggers a flush if MaxBatchRows is reached.
func (s *Store) AppendMetrics(points []model.MetricPoint) {
	s.metrics.append(points)
}

// BufferedBytes estimates the memory held by rows that are not on disk yet.
func (s *Store) BufferedBytes() int64 {
	return s.bufferedBytes.Load()
}

// FlushNow persists all currently buffered rows to Parquet segments and returns how many spans and
// metric points there were.
func (s *Store) FlushNow() (flushedTraces int, flushedMetrics int, err error) {
	n, err := s.Flush()
	return n.Spans, n.Metrics, err
}

// FlushedRows counts the rows written by Flush.
type FlushedRows struct{ Spans, Metrics, Logs, Profiles int }

// Flush persists all currently buffered rows to Parquet segments.
func (s *Store) Flush() (FlushedRows, error) {
	var n FlushedRows
	var errs [4]error
	n.Spans, errs[0] = s.spans.flush()
	n.Metrics, errs[1] = s.metrics.flush()
	n.Logs, errs[2] = s.logs.flush()
	n.Profiles, errs[3] = s.profiles.flush()
	return n, errors.Join(errs[:]...)
}

// WrittenRows returns a function that tells whether a row of the write-ahead log is in a segment.
// It covers the segments that exist now. last is the highest such row.
func (s *Store) WrittenRows() (written func(row uint64) bool, last uint64) {
	rows := s.catalog.walRows()
	if len(rows) > 0 {
		last = rows[len(rows)-1].last
	}
	return rows.contains, last
}

// QuerySpans merges matching spans from persisted Parquet segments and the hot buffer.
func (s *Store) QuerySpans(filter SpanFilter) ([]model.Span, error) {
	q := segmentQuery{
		startNs: filter.StartNs, endNs: filter.EndNs, service: filter.Service,
		traceID: filter.TraceID, traceIDs: filter.TraceIDs,
	}
	return s.spans.query(q, func(sp model.Span) bool { return matchSpan(sp, filter) }), nil
}

// QueryMetrics merges matching metric points from persisted Parquet segments and the hot buffer.
func (s *Store) QueryMetrics(filter MetricFilter) ([]model.MetricPoint, error) {
	q := segmentQuery{startNs: filter.StartNs, endNs: filter.EndNs, service: filter.Service}
	return s.metrics.query(q, func(p model.MetricPoint) bool { return matchMetric(p, filter) }), nil
}

// ExportTracesArrow writes matching spans as an Apache Arrow IPC binary stream.
func (s *Store) ExportTracesArrow(w io.Writer, filter SpanFilter) error {
	spans, err := s.QuerySpans(filter)
	if err != nil {
		return err
	}
	var recs []arrow.RecordBatch
	if len(spans) > 0 {
		rec := BuildSpansRecord(s.alloc, spans)
		defer rec.Release()
		recs = append(recs, rec)
	}
	return WriteArrowIPC(w, TracesSchema(), recs)
}

// ExportMetricsArrow writes matching metrics as an Apache Arrow IPC binary stream.
func (s *Store) ExportMetricsArrow(w io.Writer, filter MetricFilter) error {
	pts, err := s.QueryMetrics(filter)
	if err != nil {
		return err
	}
	var recs []arrow.RecordBatch
	if len(pts) > 0 {
		rec := BuildMetricsRecord(s.alloc, pts)
		defer rec.Release()
		recs = append(recs, rec)
	}
	return WriteArrowIPC(w, MetricsSchema(), recs)
}

// AcquireSegment returns the path of the segment listed as relPath. The file exists until release is
// called.
func (s *Store) AcquireSegment(relPath string) (path string, release func(), err error) {
	relPath = strings.TrimSpace(relPath)
	if relPath == "" {
		return "", nil, fmt.Errorf("missing file parameter")
	}
	relPath = filepath.ToSlash(filepath.Clean(filepath.FromSlash(relPath)))
	segs, release := s.catalog.acquire(func(seg *segment) bool { return seg.RelPath == relPath })
	if len(segs) == 0 {
		return "", nil, fmt.Errorf("segment not found")
	}
	return segs[0].Path, release, nil
}

// Stats returns current Arrow buffer counts and Parquet segment metadata.
func (s *Store) Stats() StorageStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	segs := s.catalog.List()
	diskBytes, rows := s.catalog.Totals()
	return StorageStats{
		DataDir:             s.dataDir,
		Compression:         s.cfg.Compression,
		TraceRowsBuffered:   s.spans.len(),
		MetricRowsBuffered:  s.metrics.len(),
		TraceRowsDisk:       rows["traces"],
		MetricRowsDisk:      rows["metrics"],
		TotalDiskBytes:      diskBytes,
		SegmentCount:        len(segs),
		Segments:            segs,
		FlushErrors:         s.flushErrors.Load(),
		TraceRowsDropped:    s.spans.dropped.Load(),
		MetricRowsDropped:   s.metrics.dropped.Load(),
		LogRowsBuffered:     s.logs.len(),
		LogRowsDisk:         rows["logs"],
		LogRowsDropped:      s.logs.dropped.Load(),
		ProfileRowsBuffered: s.profiles.len(),
		ProfileRowsDisk:     rows["profiles"],
		ProfileRowsDropped:  s.profiles.dropped.Load(),
		RetentionSeconds:    int64(s.cfg.Retention / time.Second),
		SegmentsExpired:     s.segmentsExpired.Load(),
		SegmentsCompacted:   s.segmentsCompacted.Load(),
	}
}

func (s *Store) loadSegment(kind, path string) (*segment, error) {
	switch kind {
	case spanTable.kind:
		return loadSegment(s, spanTable, path)
	case logTable.kind:
		return loadSegment(s, logTable, path)
	case profileTable.kind:
		return loadSegment(s, profileTable, path)
	default:
		return loadSegment(s, metricTable, path)
	}
}

func matchSpan(sp model.Span, f SpanFilter) bool {
	if f.TraceID != "" && sp.TraceID != f.TraceID {
		return false
	}
	if f.TraceIDs != nil {
		if _, ok := f.TraceIDs[sp.TraceID]; !ok {
			return false
		}
	}
	if f.Service != "" && sp.ServiceName != f.Service {
		return false
	}
	if f.StartNs > 0 && sp.EndTimeUnixNano < f.StartNs {
		return false
	}
	if f.EndNs > 0 && sp.StartTimeUnixNano > f.EndNs {
		return false
	}
	return true
}

func matchMetric(p model.MetricPoint, f MetricFilter) bool {
	if f.Name != "" && p.Name != f.Name {
		return false
	}
	if f.Service != "" && p.ServiceName != f.Service {
		return false
	}
	if f.StartNs > 0 && p.TimestampUnixNano < f.StartNs {
		return false
	}
	if f.EndNs > 0 && p.TimestampUnixNano > f.EndNs {
		return false
	}
	return true
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
