package storage

import (
	"encoding/json"
	"fmt"
	"log"
	"math/bits"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"
)

const (
	maintenanceInterval = time.Minute
	// compactionFanIn is how many segments of similar size are merged at least. Rows are therefore
	// rewritten only once for every factor of this size.
	compactionFanIn = 8
	// maxCompactedBatches and maxCompactedBytes bound a merged segment, because reading a segment
	// takes it into memory as a whole. The former is in multiples of MaxBatchRows.
	maxCompactedBatches = 16
	maxCompactedBytes   = 32 << 20
	// maxCompactionWindow bounds how far apart the rows of a merged segment were written.
	maxCompactionWindow = 24 * time.Hour
)

// Maintain deletes the segments whose retention is over at now and merges small ones. The store
// calls it regularly after Start.
//
// It may be interrupted anywhere: a merged segment replaces its sources with the rename that
// completes it, since it names them, and Catalog.load deletes any that are left.
func (s *Store) Maintain(now time.Time) {
	s.maintainMu.Lock()
	defer s.maintainMu.Unlock()
	if s.wal != nil {
		s.catalog.forgetWALRows(s.wal.OldestRow())
	}
	if s.cfg.Retention > 0 {
		s.dropExpired(now.Add(-s.cfg.Retention))
	}
	if s.cfg.Compaction {
		for !s.stopping() && compactOnce(s, spanTable, now) {
		}
		for !s.stopping() && compactOnce(s, metricTable, now) {
		}
		for !s.stopping() && compactOnce(s, logTable, now) {
		}
		for !s.stopping() && compactOnce(s, profileTable, now) {
		}
	}
	s.catalog.sweep()
}

func (s *Store) stopping() bool {
	select {
	case <-s.stopCh:
		return true
	default:
		return false
	}
}

// dropExpired takes the segments written before cutoff out of the catalog. What counts is when they
// were written: the timestamps in the data come from the senders, whose clocks may be wrong.
func (s *Store) dropExpired(cutoff time.Time) {
	var expired []*segment
	rows := int64(0)
	for _, kind := range segmentKinds {
		for _, seg := range s.catalog.snapshot(kind) {
			if seg.CreatedAt.Before(cutoff) {
				expired = append(expired, seg)
				rows += seg.RowCount
			}
		}
	}
	if len(expired) == 0 {
		return
	}
	log.Printf("storage: deleting %d segments with %d rows written before %s (retention %v)",
		len(expired), rows, cutoff.UTC().Format(time.RFC3339), s.cfg.Retention)
	s.catalog.replace(expired, nil)
	s.segmentsExpired.Add(uint64(len(expired)))
}

// compactionWindow bounds how much longer than the retention a row may be kept because it shares a
// segment with newer ones.
func (s *Store) compactionWindow() time.Duration {
	if s.cfg.Retention > 0 {
		return max(min(maxCompactionWindow, s.cfg.Retention/4), time.Millisecond)
	}
	return maxCompactionWindow
}

// compactOnce merges one group of small segments and reports whether there may be more.
func compactOnce[T row](s *Store, t table[T], now time.Time) bool {
	sources := s.compactionCandidates(t.kind)
	if sources == nil {
		return false
	}
	var rows []T
	var walRows []rowRanges
	var replaces []string
	for _, seg := range sources {
		got, err := t.read(seg.Path, s.alloc)
		if err != nil || int64(len(got)) != seg.RowCount {
			log.Printf("storage: segment %s cannot be compacted: read %d of %d rows: %v", seg.RelPath, len(got), seg.RowCount, err)
			seg.noCompact = true
			return true
		}
		rows = append(rows, got...)
		walRows = append(walRows, seg.walRows)
		// A file that could not be deleted yet would come back with the segment that names it.
		replaces = append(append(replaces, seg.RelPath), s.catalog.leftovers(seg)...)
	}
	newest := sources[len(sources)-1]
	path := s.newSegmentPath(t.kind, t.describe(rows).MinTimeNs, fmt.Sprintf("compact-%d-%d", newest.CreatedAt.UnixMilli(), now.UnixMilli()))
	merged, err := writeSegment(s, t, path, rows, newest.CreatedAt, mergeRanges(walRows...), replaces)
	if err != nil {
		log.Printf("storage: compacting %d segments failed, will retry: %v", len(sources), err)
		return false
	}
	s.catalog.replace(sources, merged)
	s.catalog.sweep()
	s.segmentsCompacted.Add(uint64(len(sources)))
	return true
}

// compactionCandidates returns segments that should become one, oldest first: at least
// compactionFanIn of about the same size, for the same day and written within one window.
func (s *Store) compactionCandidates(kind string) []*segment {
	type group struct {
		dir    string
		window int64
		tier   int
	}
	maxRows := int64(maxCompactedBatches * s.cfg.MaxBatchRows)
	window := s.compactionWindow().Milliseconds()
	groups := make(map[group][]*segment)
	for _, seg := range s.catalog.snapshot(kind) {
		if seg.noCompact || seg.RowCount <= 0 ||
			seg.RowCount > maxRows/compactionFanIn || seg.SizeBytes > maxCompactedBytes/compactionFanIn {
			continue
		}
		key := group{filepath.Dir(seg.Path), seg.CreatedAt.UnixMilli() / window, bits.Len64(uint64(seg.RowCount)-1) / 3}
		groups[key] = append(groups[key], seg)
	}
	for _, segs := range groups {
		if len(segs) < compactionFanIn {
			continue
		}
		n, rows, size := 0, int64(0), int64(0)
		for _, seg := range segs {
			if rows+seg.RowCount > maxRows || size+seg.SizeBytes > maxCompactedBytes {
				break
			}
			n, rows, size = n+1, rows+seg.RowCount, size+seg.SizeBytes
		}
		return segs[:n]
	}
	return nil
}

// newSegmentPath returns an unused path for a segment whose oldest row is from minNs. prefix ends in
// the time that segmentCreationTime reads.
func (s *Store) newSegmentPath(kind string, minNs int64, prefix string) string {
	t := time.Unix(0, minNs).UTC()
	if minNs <= 0 {
		t = time.Now().UTC()
	}
	for {
		name := fmt.Sprintf("%s-%d.parquet", prefix, s.seq.Add(1))
		path := filepath.Join(s.dataDir, kind, t.Format("2006-01-02"), name)
		if _, err := os.Lstat(path); err != nil {
			return path
		}
	}
}

// segmentCreationTime reads the time from a segment's file name, which survives copying. For other
// names it returns modTime.
func segmentCreationTime(name string, modTime time.Time) time.Time {
	parts := strings.Split(name, "-")
	if len(parts) >= 3 && (parts[0] == "part" || parts[0] == "compact") {
		if ms, err := strconv.ParseInt(parts[1], 10, 64); err == nil && ms > 0 {
			return time.UnixMilli(ms)
		}
	}
	return modTime
}

// segmentFileInfo is what a segment's file says about itself besides its rows. Files without it, as
// written by older versions, are fine.
type segmentFileInfo struct {
	walRows  rowRanges
	replaces []string
}

const (
	walRowsKey  = "stratum.wal_rows"
	replacesKey = "stratum.replaces"
)

func (i segmentFileInfo) encode() map[string]string {
	out := make(map[string]string)
	if len(i.walRows) > 0 {
		out[walRowsKey] = i.walRows.encode()
	}
	if len(i.replaces) > 0 {
		data, _ := json.Marshal(i.replaces)
		out[replacesKey] = string(data)
	}
	return out
}

func readSegmentFileInfo(path string) (segmentFileInfo, error) {
	var info segmentFileInfo
	pf, err := file.OpenParquetFile(path, false)
	if err != nil {
		return info, err
	}
	defer pf.Close()
	kv := pf.MetaData().KeyValueMetadata()
	if text := kv.FindValue(walRowsKey); text != nil {
		if info.walRows, err = decodeRowRanges(*text); err != nil {
			return info, err
		}
	}
	if text := kv.FindValue(replacesKey); text != nil {
		var names []string
		if err := json.Unmarshal([]byte(*text), &names); err != nil {
			return info, err
		}
		for _, name := range names {
			// These files get deleted, so nothing but segments may be named.
			kind, _, _ := strings.Cut(name, "/")
			if filepath.IsLocal(filepath.FromSlash(name)) && containsString(segmentKinds, kind) && strings.HasSuffix(name, ".parquet") {
				info.replaces = append(info.replaces, name)
			}
		}
	}
	return info, nil
}
