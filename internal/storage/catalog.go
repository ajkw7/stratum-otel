package storage

import (
	"errors"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// segmentKinds are the kinds of segments, each stored in the directory of that name.
var segmentKinds = []string{"traces", "metrics", "logs", "profiles"}

// SegmentMeta records summary metadata for a persisted Parquet segment file.
type SegmentMeta struct {
	Kind        string    `json:"kind"` // one of segmentKinds
	Path        string    `json:"-"`
	RelPath     string    `json:"rel_path"`
	RowCount    int64     `json:"row_count"`
	SizeBytes   int64     `json:"size_bytes"`
	MinTimeNs   int64     `json:"min_time_ns"`
	MaxTimeNs   int64     `json:"max_time_ns"`
	Services    []string  `json:"services,omitempty"`
	MetricNames []string  `json:"metric_names,omitempty"`
	CreatedAt   time.Time `json:"created_at"` // when its newest rows were first written to disk
}

// segment is a file in the catalog. Everything but the fields marked otherwise is constant once it
// has been added.
type segment struct {
	SegmentMeta
	traces    traceFilter // of its trace IDs; nil if it has none
	profiles  profileRows // of a segment of profiles
	replaces  []string    // RelPaths of the files whose rows were compacted into this one
	noCompact bool        // it could not be read back; used only by the maintenance

	walRows rowRanges // rows that the write-ahead log may still hold; guarded by Catalog.mu
	readers int       // guarded by Catalog.mu
}

// segmentQuery says which segments may hold the wanted rows.
type segmentQuery struct {
	kind           string
	startNs, endNs int64
	service        string
	traceID        string
	traceIDs       map[string]struct{} // when non-nil, only these traces
}

func (q segmentQuery) matches(seg *segment) bool {
	if seg.Kind != q.kind {
		return false
	}
	if q.startNs > 0 && seg.MaxTimeNs > 0 && seg.MaxTimeNs < q.startNs {
		return false
	}
	if q.endNs > 0 && seg.MinTimeNs > 0 && seg.MinTimeNs > q.endNs {
		return false
	}
	if q.service != "" && len(seg.Services) > 0 && !containsString(seg.Services, q.service) {
		return false
	}
	if seg.traces == nil {
		return true
	}
	if q.traceID != "" && !seg.traces.mayContain(q.traceID) {
		return false
	}
	if q.traceIDs != nil {
		for id := range q.traceIDs {
			if seg.traces.mayContain(id) {
				return true
			}
		}
		return false
	}
	return true
}

// Catalog tracks persisted Parquet segments for time-range, service and trace-ID pruning. A segment
// taken out of it keeps its file until the queries reading it are done.
type Catalog struct {
	mu       sync.RWMutex
	dataDir  string
	segments []*segment
	retired  []*segment // taken out, file not deleted yet
}

// NewCatalog creates a new empty segment catalog rooted at dataDir.
func NewCatalog(dataDir string) *Catalog {
	return &Catalog{
		dataDir: dataDir,
	}
}

// add inserts a newly written Parquet segment into the catalog.
func (c *Catalog) add(seg *segment) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.segments = append(c.segments, seg)
}

// replace takes old out of the catalog and, unless it is nil, inserts merged in the same step, so
// that every query sees either the one or the other.
func (c *Catalog) replace(old []*segment, merged *segment) {
	gone := make(map[*segment]bool, len(old))
	for _, seg := range old {
		gone[seg] = true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	kept := make([]*segment, 0, len(c.segments)+1)
	for _, seg := range c.segments {
		if gone[seg] {
			c.retired = append(c.retired, seg)
		} else {
			kept = append(kept, seg)
		}
	}
	if merged != nil {
		kept = append(kept, merged)
	}
	c.segments = kept
}

// sweep deletes the files of segments that were taken out and are no longer read. Those it cannot
// delete, for instance because another program has them open, are left for the next call.
func (c *Catalog) sweep() {
	c.mu.Lock()
	var unused, inUse []*segment
	for _, seg := range c.retired {
		if seg.readers > 0 {
			inUse = append(inUse, seg)
		} else {
			unused = append(unused, seg)
		}
	}
	c.retired = inUse
	c.mu.Unlock()

	for _, seg := range unused {
		if err := c.deleteFiles(seg); err != nil {
			log.Printf("storage: deleting segment %s failed, will retry: %v", seg.RelPath, err)
			c.mu.Lock()
			c.retired = append(c.retired, seg)
			c.mu.Unlock()
		}
	}
}

// deleteFiles deletes seg's file, after any that it replaced: those would count again without it.
func (c *Catalog) deleteFiles(seg *segment) error {
	for _, rel := range append(c.leftovers(seg), seg.RelPath) {
		if err := os.Remove(filepath.Join(c.dataDir, filepath.FromSlash(rel))); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// leftovers returns those of the files replaced by seg that still exist.
func (c *Catalog) leftovers(seg *segment) []string {
	var out []string
	for _, rel := range seg.replaces {
		if _, err := os.Lstat(filepath.Join(c.dataDir, filepath.FromSlash(rel))); !errors.Is(err, fs.ErrNotExist) {
			out = append(out, rel)
		}
	}
	return out
}

// List returns a snapshot of all segments sorted newest-first.
func (c *Catalog) List() []SegmentMeta {
	c.mu.RLock()
	out := make([]SegmentMeta, len(c.segments))
	for i, seg := range c.segments {
		out[i] = seg.SegmentMeta
	}
	c.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		return out[i].MaxTimeNs > out[j].MaxTimeNs
	})
	return out
}

// snapshot returns the segments of one kind, oldest first.
func (c *Catalog) snapshot(kind string) []*segment {
	c.mu.RLock()
	var out []*segment
	for _, seg := range c.segments {
		if seg.Kind == kind {
			out = append(out, seg)
		}
	}
	c.mu.RUnlock()
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out
}

// acquire returns the segments that match accepts. Their files exist until release is called.
func (c *Catalog) acquire(match func(*segment) bool) (segs []*segment, release func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, seg := range c.segments {
		if match(seg) {
			seg.readers++
			segs = append(segs, seg)
		}
	}
	return segs, sync.OnceFunc(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, seg := range segs {
			seg.readers--
		}
	})
}

// load scans the directories of all kinds for existing Parquet segments. It finishes what a crash
// interrupted: files whose rows were already merged into another one, and files that were not
// written completely, are deleted.
func (c *Catalog) load(read func(kind, path string) (*segment, error)) error {
	var loaded []*segment
	replaced := make(map[string]bool)
	for _, kind := range segmentKinds {
		root := filepath.Join(c.dataDir, kind)
		if _, err := os.Stat(root); os.IsNotExist(err) {
			continue
		}
		err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			name := strings.ToLower(d.Name())
			if !d.IsDir() && strings.HasSuffix(name, ".parquet"+tmpSuffix) {
				_ = os.Remove(path)
				return nil
			}
			if d.IsDir() || !strings.HasSuffix(name, ".parquet") {
				return nil
			}
			seg, rerr := read(kind, path)
			if rerr != nil {
				return nil // skip corrupt/partial files gracefully
			}
			rel, _ := filepath.Rel(c.dataDir, path)
			seg.Kind = kind
			seg.Path = path
			seg.RelPath = filepath.ToSlash(rel)
			for _, old := range seg.replaces {
				replaced[old] = true
			}
			loaded = append(loaded, seg)
			return nil
		})
		if err != nil {
			return err
		}
	}

	c.mu.Lock()
	c.segments = nil
	for _, seg := range loaded {
		if replaced[seg.RelPath] {
			c.retired = append(c.retired, seg)
		} else {
			c.segments = append(c.segments, seg)
		}
	}
	c.mu.Unlock()
	c.sweep()
	return nil
}

// Totals returns the total disk bytes, and the rows per kind across all segments.
func (c *Catalog) Totals() (diskBytes int64, rows map[string]int64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	rows = make(map[string]int64)
	for _, s := range c.segments {
		diskBytes += s.SizeBytes
		rows[s.Kind] += s.RowCount
	}
	return diskBytes, rows
}

// walRows returns all rows known to be on disk that the write-ahead log may still hold.
func (c *Catalog) walRows() rowRanges {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var all []rowRanges
	for _, seg := range c.segments {
		all = append(all, seg.walRows)
	}
	return mergeRanges(all...)
}

// forgetWALRows drops what is known about rows before oldest, which the write-ahead log no longer
// holds.
func (c *Catalog) forgetWALRows(oldest uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, seg := range c.segments {
		if n := len(seg.walRows); n > 0 && seg.walRows[n-1].last < oldest {
			seg.walRows = nil
		}
	}
}

func containsString(slice []string, target string) bool {
	for _, s := range slice {
		if s == target {
			return true
		}
	}
	return false
}
