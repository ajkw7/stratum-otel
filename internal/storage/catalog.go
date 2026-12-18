package storage

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// SegmentMeta records summary metadata for a persisted Parquet segment file.
type SegmentMeta struct {
	Kind        string    `json:"kind"` // "traces" or "metrics"
	Path        string    `json:"-"`
	RelPath     string    `json:"rel_path"`
	RowCount    int64     `json:"row_count"`
	SizeBytes   int64     `json:"size_bytes"`
	MinTimeNs   int64     `json:"min_time_ns"`
	MaxTimeNs   int64     `json:"max_time_ns"`
	Services    []string  `json:"services,omitempty"`
	MetricNames []string  `json:"metric_names,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// Catalog tracks persisted Parquet segments for time-range and service pruning.
type Catalog struct {
	mu       sync.RWMutex
	dataDir  string
	segments []SegmentMeta
}

// NewCatalog creates a new empty segment catalog rooted at dataDir.
func NewCatalog(dataDir string) *Catalog {
	return &Catalog{
		dataDir: dataDir,
	}
}

// Add inserts a newly written Parquet segment into the catalog.
func (c *Catalog) Add(meta SegmentMeta) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.segments = append(c.segments, meta)
}

// List returns a snapshot of all segments sorted newest-first.
func (c *Catalog) List() []SegmentMeta {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := make([]SegmentMeta, len(c.segments))
	copy(out, c.segments)
	sort.Slice(out, func(i, j int) bool {
		return out[i].MaxTimeNs > out[j].MaxTimeNs
	})
	return out
}

// MatchSegments returns segments of the given kind overlapping [startNs, endNs]
// and optionally containing the given service name.
func (c *Catalog) MatchSegments(kind string, startNs, endNs int64, service string) []SegmentMeta {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var out []SegmentMeta
	for _, seg := range c.segments {
		if seg.Kind != kind {
			continue
		}
		if startNs > 0 && seg.MaxTimeNs > 0 && seg.MaxTimeNs < startNs {
			continue
		}
		if endNs > 0 && seg.MinTimeNs > 0 && seg.MinTimeNs > endNs {
			continue
		}
		if service != "" && len(seg.Services) > 0 && !containsString(seg.Services, service) {
			continue
		}
		out = append(out, seg)
	}
	return out
}

// LoadFromDisk scans <dataDir>/traces and <dataDir>/metrics for existing Parquet segments.
func (c *Catalog) LoadFromDisk(readMeta func(kind, path string) (SegmentMeta, error)) error {
	var loaded []SegmentMeta
	for _, kind := range []string{"traces", "metrics"} {
		root := filepath.Join(c.dataDir, kind)
		if _, err := os.Stat(root); os.IsNotExist(err) {
			continue
		}
		err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(strings.ToLower(d.Name()), ".parquet") {
				return nil
			}
			meta, rerr := readMeta(kind, path)
			if rerr != nil {
				return nil // skip corrupt/partial files gracefully
			}
			rel, _ := filepath.Rel(c.dataDir, path)
			meta.Kind = kind
			meta.Path = path
			meta.RelPath = filepath.ToSlash(rel)
			loaded = append(loaded, meta)
			return nil
		})
		if err != nil {
			return err
		}
	}

	c.mu.Lock()
	c.segments = loaded
	c.mu.Unlock()
	return nil
}

// Totals returns total disk bytes, trace rows, and metric rows across all segments.
func (c *Catalog) Totals() (diskBytes int64, traceRows int64, metricRows int64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, s := range c.segments {
		diskBytes += s.SizeBytes
		if s.Kind == "traces" {
			traceRows += s.RowCount
		} else if s.Kind == "metrics" {
			metricRows += s.RowCount
		}
	}
	return diskBytes, traceRows, metricRows
}

func containsString(slice []string, target string) bool {
	for _, s := range slice {
		if s == target {
			return true
		}
	}
	return false
}
