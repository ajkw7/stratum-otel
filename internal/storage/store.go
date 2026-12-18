package storage

import (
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
	TraceID string
	Service string
	StartNs int64
	EndNs   int64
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
	DataDir            string        `json:"data_dir"`
	Compression        string        `json:"compression"`
	TraceRowsBuffered  int           `json:"trace_rows_buffered"`
	MetricRowsBuffered int           `json:"metric_rows_buffered"`
	TraceRowsDisk      int64         `json:"trace_rows_disk"`
	MetricRowsDisk     int64         `json:"metric_rows_disk"`
	TotalDiskBytes     int64         `json:"total_disk_bytes"`
	SegmentCount       int           `json:"segment_count"`
	Segments           []SegmentMeta `json:"segments"`
}

// Store manages hot in-memory telemetry buffers backed by columnar Apache Arrow / Parquet files.
type Store struct {
	dataDir string
	cfg     config.StorageConfig
	alloc   memory.Allocator
	catalog *Catalog

	mu        sync.RWMutex
	spanBuf   []model.Span
	metricBuf []model.MetricPoint

	seq      atomic.Uint64
	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// NewStore creates a Store rooted at dataDir and loads any existing Parquet segments into the catalog.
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

	s := &Store{
		dataDir: dataDir,
		cfg:     cfg,
		alloc:   memory.NewGoAllocator(),
		catalog: NewCatalog(dataDir),
		stopCh:  make(chan struct{}),
	}

	if err := s.catalog.LoadFromDisk(s.scanSegmentMeta); err != nil {
		return nil, fmt.Errorf("scan existing parquet segments: %w", err)
	}
	return s, nil
}

// Start launches the periodic background Parquet flush goroutine.
func (s *Store) Start() {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(s.cfg.FlushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopCh:
				return
			case <-ticker.C:
				_, _, _ = s.FlushNow()
			}
		}
	}()
}

// Close stops background flushing and persists any remaining buffered rows to Parquet.
func (s *Store) Close() error {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
	s.wg.Wait()
	_, _, err := s.FlushNow()
	return err
}

// AppendSpans adds sampled spans to the hot buffer and triggers a flush if MaxBatchRows is reached.
func (s *Store) AppendSpans(spans []model.Span) {
	if len(spans) == 0 {
		return
	}
	var toFlush []model.Span
	s.mu.Lock()
	s.spanBuf = append(s.spanBuf, spans...)
	if len(s.spanBuf) >= s.cfg.MaxBatchRows {
		toFlush = s.spanBuf
		s.spanBuf = nil
	}
	s.mu.Unlock()

	if len(toFlush) > 0 {
		_ = s.flushSpans(toFlush)
	}
}

// AppendMetrics adds metric points to the hot buffer and triggers a flush if MaxBatchRows is reached.
func (s *Store) AppendMetrics(points []model.MetricPoint) {
	if len(points) == 0 {
		return
	}
	var toFlush []model.MetricPoint
	s.mu.Lock()
	s.metricBuf = append(s.metricBuf, points...)
	if len(s.metricBuf) >= s.cfg.MaxBatchRows {
		toFlush = s.metricBuf
		s.metricBuf = nil
	}
	s.mu.Unlock()

	if len(toFlush) > 0 {
		_ = s.flushMetrics(toFlush)
	}
}

// FlushNow persists all currently buffered spans and metrics to Parquet segments.
func (s *Store) FlushNow() (flushedTraces int, flushedMetrics int, err error) {
	s.mu.Lock()
	spans := s.spanBuf
	s.spanBuf = nil
	metrics := s.metricBuf
	s.metricBuf = nil
	s.mu.Unlock()

	if len(spans) > 0 {
		if ferr := s.flushSpans(spans); ferr != nil {
			s.mu.Lock()
			s.spanBuf = append(spans, s.spanBuf...)
			s.mu.Unlock()
			return 0, 0, ferr
		}
		flushedTraces = len(spans)
	}
	if len(metrics) > 0 {
		if ferr := s.flushMetrics(metrics); ferr != nil {
			s.mu.Lock()
			s.metricBuf = append(metrics, s.metricBuf...)
			s.mu.Unlock()
			return flushedTraces, 0, ferr
		}
		flushedMetrics = len(metrics)
	}
	return flushedTraces, flushedMetrics, nil
}

// QuerySpans merges matching spans from persisted Parquet segments and the hot buffer.
func (s *Store) QuerySpans(filter SpanFilter) ([]model.Span, error) {
	segs := s.catalog.MatchSegments("traces", filter.StartNs, filter.EndNs, filter.Service)
	var out []model.Span

	for _, seg := range segs {
		rows, err := ReadParquetSpans(seg.Path, s.alloc)
		if err != nil {
			continue
		}
		for _, sp := range rows {
			if matchSpan(sp, filter) {
				out = append(out, sp)
			}
		}
	}

	s.mu.RLock()
	for _, sp := range s.spanBuf {
		if matchSpan(sp, filter) {
			out = append(out, sp)
		}
	}
	s.mu.RUnlock()
	return out, nil
}

// QueryMetrics merges matching metric points from persisted Parquet segments and the hot buffer.
func (s *Store) QueryMetrics(filter MetricFilter) ([]model.MetricPoint, error) {
	segs := s.catalog.MatchSegments("metrics", filter.StartNs, filter.EndNs, filter.Service)
	var out []model.MetricPoint

	for _, seg := range segs {
		rows, err := ReadParquetMetrics(seg.Path, s.alloc)
		if err != nil {
			continue
		}
		for _, p := range rows {
			if matchMetric(p, filter) {
				out = append(out, p)
			}
		}
	}

	s.mu.RLock()
	for _, p := range s.metricBuf {
		if matchMetric(p, filter) {
			out = append(out, p)
		}
	}
	s.mu.RUnlock()
	return out, nil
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

// SegmentPath validates and resolves a relative Parquet segment path inside dataDir.
func (s *Store) SegmentPath(relPath string) (string, error) {
	relPath = strings.TrimSpace(relPath)
	if relPath == "" {
		return "", fmt.Errorf("missing file parameter")
	}
	cleaned := filepath.Clean(filepath.FromSlash(relPath))
	if filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "..") {
		return "", fmt.Errorf("invalid segment path")
	}
	absBase, err := filepath.Abs(s.dataDir)
	if err != nil {
		return "", err
	}
	absTarget, err := filepath.Abs(filepath.Join(absBase, cleaned))
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(absTarget, absBase+string(os.PathSeparator)) {
		return "", fmt.Errorf("segment path escapes data directory")
	}
	if _, err := os.Stat(absTarget); err != nil {
		return "", fmt.Errorf("segment not found")
	}
	return absTarget, nil
}

// Stats returns current Arrow buffer counts and Parquet segment metadata.
func (s *Store) Stats() StorageStats {
	s.mu.RLock()
	trBuf := len(s.spanBuf)
	mBuf := len(s.metricBuf)
	s.mu.RUnlock()

	segs := s.catalog.List()
	diskBytes, trDisk, mDisk := s.catalog.Totals()
	return StorageStats{
		DataDir:            s.dataDir,
		Compression:        s.cfg.Compression,
		TraceRowsBuffered:  trBuf,
		MetricRowsBuffered: mBuf,
		TraceRowsDisk:      trDisk,
		MetricRowsDisk:     mDisk,
		TotalDiskBytes:     diskBytes,
		SegmentCount:       len(segs),
		Segments:           segs,
	}
}

func (s *Store) flushSpans(spans []model.Span) error {
	rec := BuildSpansRecord(s.alloc, spans)
	defer rec.Release()

	minNs, maxNs := spans[0].StartTimeUnixNano, spans[0].EndTimeUnixNano
	svcSet := make(map[string]struct{})
	for _, sp := range spans {
		if sp.StartTimeUnixNano < minNs {
			minNs = sp.StartTimeUnixNano
		}
		if sp.EndTimeUnixNano > maxNs {
			maxNs = sp.EndTimeUnixNano
		}
		svcSet[sp.ServiceName] = struct{}{}
	}
	path := s.nextSegmentPath("traces", minNs)
	sizeBytes, err := WriteParquet(path, rec, s.cfg.Compression)
	if err != nil {
		return err
	}
	rel, _ := filepath.Rel(s.dataDir, path)
	s.catalog.Add(SegmentMeta{
		Kind:      "traces",
		Path:      path,
		RelPath:   filepath.ToSlash(rel),
		RowCount:  int64(len(spans)),
		SizeBytes: sizeBytes,
		MinTimeNs: minNs,
		MaxTimeNs: maxNs,
		Services:  sortedKeys(svcSet),
		CreatedAt: time.Now().UTC(),
	})
	return nil
}

func (s *Store) flushMetrics(points []model.MetricPoint) error {
	rec := BuildMetricsRecord(s.alloc, points)
	defer rec.Release()

	minNs, maxNs := points[0].TimestampUnixNano, points[0].TimestampUnixNano
	svcSet := make(map[string]struct{})
	nameSet := make(map[string]struct{})
	for _, p := range points {
		if p.TimestampUnixNano < minNs {
			minNs = p.TimestampUnixNano
		}
		if p.TimestampUnixNano > maxNs {
			maxNs = p.TimestampUnixNano
		}
		svcSet[p.ServiceName] = struct{}{}
		nameSet[p.Name] = struct{}{}
	}
	path := s.nextSegmentPath("metrics", minNs)
	sizeBytes, err := WriteParquet(path, rec, s.cfg.Compression)
	if err != nil {
		return err
	}
	rel, _ := filepath.Rel(s.dataDir, path)
	s.catalog.Add(SegmentMeta{
		Kind:        "metrics",
		Path:        path,
		RelPath:     filepath.ToSlash(rel),
		RowCount:    int64(len(points)),
		SizeBytes:   sizeBytes,
		MinTimeNs:   minNs,
		MaxTimeNs:   maxNs,
		Services:    sortedKeys(svcSet),
		MetricNames: sortedKeys(nameSet),
		CreatedAt:   time.Now().UTC(),
	})
	return nil
}

func (s *Store) scanSegmentMeta(kind, path string) (SegmentMeta, error) {
	info, err := os.Stat(path)
	if err != nil {
		return SegmentMeta{}, err
	}
	meta := SegmentMeta{
		SizeBytes: info.Size(),
		CreatedAt: info.ModTime().UTC(),
	}
	if kind == "traces" {
		rows, err := ReadParquetSpans(path, s.alloc)
		if err != nil || len(rows) == 0 {
			return meta, err
		}
		meta.RowCount = int64(len(rows))
		meta.MinTimeNs = rows[0].StartTimeUnixNano
		meta.MaxTimeNs = rows[0].EndTimeUnixNano
		svcSet := make(map[string]struct{})
		for _, sp := range rows {
			if sp.StartTimeUnixNano < meta.MinTimeNs {
				meta.MinTimeNs = sp.StartTimeUnixNano
			}
			if sp.EndTimeUnixNano > meta.MaxTimeNs {
				meta.MaxTimeNs = sp.EndTimeUnixNano
			}
			svcSet[sp.ServiceName] = struct{}{}
		}
		meta.Services = sortedKeys(svcSet)
		return meta, nil
	}

	rows, err := ReadParquetMetrics(path, s.alloc)
	if err != nil || len(rows) == 0 {
		return meta, err
	}
	meta.RowCount = int64(len(rows))
	meta.MinTimeNs = rows[0].TimestampUnixNano
	meta.MaxTimeNs = rows[0].TimestampUnixNano
	svcSet := make(map[string]struct{})
	nameSet := make(map[string]struct{})
	for _, p := range rows {
		if p.TimestampUnixNano < meta.MinTimeNs {
			meta.MinTimeNs = p.TimestampUnixNano
		}
		if p.TimestampUnixNano > meta.MaxTimeNs {
			meta.MaxTimeNs = p.TimestampUnixNano
		}
		svcSet[p.ServiceName] = struct{}{}
		nameSet[p.Name] = struct{}{}
	}
	meta.Services = sortedKeys(svcSet)
	meta.MetricNames = sortedKeys(nameSet)
	return meta, nil
}

func (s *Store) nextSegmentPath(kind string, minNs int64) string {
	t := time.Unix(0, minNs).UTC()
	if minNs <= 0 {
		t = time.Now().UTC()
	}
	day := t.Format("2006-01-02")
	seq := s.seq.Add(1)
	name := fmt.Sprintf("part-%d-%d.parquet", time.Now().UnixMilli(), seq)
	return filepath.Join(s.dataDir, kind, day, name)
}

func matchSpan(sp model.Span, f SpanFilter) bool {
	if f.TraceID != "" && sp.TraceID != f.TraceID {
		return false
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
