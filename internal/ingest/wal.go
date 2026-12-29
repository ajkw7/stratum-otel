package ingest

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/storage"
)

const (
	walMagic  = "SOTWAL1\n"
	walSuffix = ".wal"
	// walRecordHeader is the size of what precedes a record's body: the body's length, a checksum
	// of all that follows it, the kind, the number of the first row and the number of rows.
	walRecordHeader = 4 + 4 + 1 + 8 + 4

	minWALFileBytes = 1 << 20
	maxWALFileBytes = 64 << 20
	// walFileAge is how long a file is written to. A file is deleted once all its rows are
	// settled, so a shorter time means less to read after a crash.
	walFileAge = 10 * time.Second
	// walRetryDelay pauses the log after a failed write, so that a full disk is not tried for
	// every request.
	walRetryDelay = 5 * time.Second
	walTick       = time.Second

	walSpans    byte = 1
	walMetrics  byte = 2
	walLogs     byte = 3
	walProfiles byte = 4
)

var walChecksum = crc32.MakeTable(crc32.Castagnoli)

// WALOptions configures a WAL.
type WALOptions struct {
	// MaxBytes bounds the size of the log. While it is full, data is accepted without being logged.
	MaxBytes int64
	// SyncInterval is how often the log is forced to disk. Zero does it before each request is
	// answered, a negative value leaves it to the operating system. A crash of the process alone
	// loses nothing in any case.
	SyncInterval time.Duration
	// ReplayOnly reads what an earlier process left but logs nothing new.
	ReplayOnly bool
	// Flush is called when the log is half full. It should write out the rows held in memory.
	Flush func()
}

// WALStats describes the state of the write-ahead log.
type WALStats struct {
	Files        int    `json:"files"`
	Bytes        int64  `json:"bytes"`
	RowsUnlogged uint64 `json:"rows_unlogged"` // accepted while the log was full or failing
	WriteErrors  uint64 `json:"write_errors"`
	RowsReplayed uint64 `json:"rows_replayed"`
}

// WAL is a write-ahead log: accepted rows are appended to it before they enter the buffers in
// memory, and stay there until they are settled, that is written to a segment or dropped. After a
// crash the rows left are replayed.
//
// Each row has a number that is never used again. The segments list the numbers of their rows, and
// the replay skips those. A nil WAL does nothing.
type WAL struct {
	dir  string
	opts WALOptions

	mu       sync.Mutex
	files    []*walFile // in the order of their rows; only the last one may be open
	nextRow  uint64     // zero until the replay is done
	bytes    int64
	retryAt  time.Time
	loggedAt time.Time
	closed   bool
	stats    WALStats

	written uint64 // counts records
	syncMu  sync.Mutex
	synced  uint64 // value of written up to which all is on disk; guarded by syncMu

	pressure chan struct{}
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

type walFile struct {
	path        string
	first, last uint64 // rows
	size        int64
	pending     int // rows not settled
	createdAt   time.Time
	file        *os.File // nil when nothing more is appended
	unread      bool     // not replayed yet
}

// OpenWAL opens the log in dir. Call Replay before anything is logged.
func OpenWAL(dir string, opts WALOptions) (*WAL, error) {
	entries, err := os.ReadDir(dir)
	if err != nil && !(opts.ReplayOnly && errors.Is(err, fs.ErrNotExist)) {
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("open write-ahead log: %w", err)
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create write-ahead log: %w", err)
		}
		storage.SyncDir(filepath.Dir(dir))
	}
	w := &WAL{dir: dir, opts: opts, pressure: make(chan struct{}, 1), stopCh: make(chan struct{})}
	for _, entry := range entries {
		name, ok := strings.CutSuffix(entry.Name(), walSuffix)
		first, err := strconv.ParseUint(name, 10, 64)
		if !ok || err != nil {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, fmt.Errorf("open write-ahead log: %w", err)
		}
		w.files = append(w.files, &walFile{path: filepath.Join(dir, entry.Name()), first: first, last: first, size: info.Size(), unread: true})
		w.bytes += info.Size()
	}
	sort.Slice(w.files, func(i, j int) bool { return w.files[i].first < w.files[j].first })
	return w, nil
}

// walSink receives the rows read from the log.
type walSink struct {
	spans    func([]model.Span)
	metrics  func([]model.MetricPoint)
	logs     func([]model.LogRecord)
	profiles func([]model.ProfileSample)
}

// read passes the rows of the files that were there when the log was opened, except those that
// skip accepts, to sink. It does not change the log.
func (w *WAL) read(file *walFile, skip func(uint64) bool, sink walSink) error {
	f, err := os.Open(file.path)
	if err != nil {
		return err
	}
	defer f.Close()
	in := bufio.NewReaderSize(f, 1<<20)
	left := file.size
	magic := make([]byte, len(walMagic))
	if _, err := io.ReadFull(in, magic); err != nil {
		return ignoreEOF(err) // the crash came right after the file was created
	}
	if string(magic) != walMagic {
		if bytes.Equal(magic, make([]byte, len(magic))) {
			return nil // it was never synced
		}
		return errors.New("not a write-ahead log of this version")
	}
	left -= int64(len(walMagic))
	for left > 0 {
		rec, err := readWALRecord(in, left)
		if errors.Is(err, errTornRecord) {
			// What a crash cut off was not acknowledged, or not synced yet.
			log.Printf("ingest: %s ends in an incomplete record, ignoring its last %d bytes", file.path, left)
			return nil
		}
		if err != nil {
			return err
		}
		left -= int64(walRecordHeader + len(rec.body))
		file.last = max(file.last, rec.first+uint64(rec.count)-1)
		switch rec.kind {
		case walSpans:
			err = decodeWALRows(rec, skip, func(s *model.Span, row uint64) { s.WALRow = row }, sink.spans)
		case walMetrics:
			err = decodeWALRows(rec, skip, func(p *model.MetricPoint, row uint64) { p.WALRow = row }, sink.metrics)
		case walLogs:
			err = decodeWALRows(rec, skip, func(r *model.LogRecord, row uint64) { r.WALRow = row }, sink.logs)
		case walProfiles:
			err = decodeWALRows(rec, skip, func(p *model.ProfileSample, row uint64) { p.WALRow = row }, sink.profiles)
		default:
			err = fmt.Errorf("unknown kind %d", rec.kind)
		}
		if err != nil {
			log.Printf("ingest: skipping %d rows in %s: %v", rec.count, file.path, err)
		}
	}
	return nil
}

func ignoreEOF(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return nil
	}
	return err
}

var errTornRecord = errors.New("incomplete record")

type walRecord struct {
	kind  byte
	first uint64
	count uint32
	body  []byte
}

// readWALRecord reads the next record of a file with left more bytes.
func readWALRecord(in io.Reader, left int64) (walRecord, error) {
	var head [walRecordHeader]byte
	if left < walRecordHeader {
		return walRecord{}, errTornRecord
	}
	if _, err := io.ReadFull(in, head[:]); err != nil {
		return walRecord{}, tornIfEOF(err)
	}
	size := int64(binary.LittleEndian.Uint32(head[0:]))
	// An area that was never written reads as zeros, whose checksum would be right.
	if size == 0 || size > left-walRecordHeader {
		return walRecord{}, errTornRecord
	}
	rec := walRecord{
		kind: head[8], first: binary.LittleEndian.Uint64(head[9:]), count: binary.LittleEndian.Uint32(head[17:]),
		body: make([]byte, size),
	}
	if _, err := io.ReadFull(in, rec.body); err != nil {
		return walRecord{}, tornIfEOF(err)
	}
	if walRecordChecksum(rec.body, head[8:]) != binary.LittleEndian.Uint32(head[4:]) || rec.count == 0 {
		return walRecord{}, errTornRecord
	}
	return rec, nil
}

func tornIfEOF(err error) error {
	if ignoreEOF(err) == nil {
		return errTornRecord
	}
	return err
}

func walRecordChecksum(body, head []byte) uint32 {
	return crc32.Update(crc32.Checksum(body, walChecksum), walChecksum, head)
}

func decodeWALRows[T any](rec walRecord, skip func(uint64) bool, number func(*T, uint64), deliver func([]T)) error {
	var rows []T
	if err := gob.NewDecoder(bytes.NewReader(rec.body)).Decode(&rows); err != nil {
		return err
	}
	if len(rows) != int(rec.count) {
		return fmt.Errorf("found %d rows", len(rows))
	}
	kept := rows[:0]
	for i := range rows {
		row := rec.first + uint64(i)
		if skip(row) {
			continue
		}
		number(&rows[i], row)
		kept = append(kept, rows[i])
	}
	if len(kept) > 0 {
		deliver(kept)
	}
	return nil
}

// scan is a Replay that leaves the log as it is.
func (w *WAL) scan(skip func(uint64) bool, spans func([]model.Span)) error {
	for _, file := range w.files {
		sink := walSink{
			spans:    spans,
			metrics:  func([]model.MetricPoint) {},
			logs:     func([]model.LogRecord) {},
			profiles: func([]model.ProfileSample) {},
		}
		if err := w.read(file, skip, sink); err != nil {
			return fmt.Errorf("read write-ahead log %s: %w", file.path, err)
		}
	}
	return nil
}

// Replay passes on the rows an earlier process has not settled, in the order they were logged, and
// starts the log. written tells whether a row is in a segment, and lastWritten is the highest such
// row. sink may settle rows.
func (w *WAL) Replay(written func(uint64) bool, lastWritten uint64, sink walSink) error {
	last := lastWritten
	old := append([]*walFile(nil), w.files...)
	for _, file := range old {
		expect := func(rows int) {
			w.mu.Lock()
			defer w.mu.Unlock()
			file.pending += rows
			w.stats.RowsReplayed += uint64(rows)
		}
		err := w.read(file, written, walSink{
			spans:    func(rows []model.Span) { expect(len(rows)); sink.spans(rows) },
			metrics:  func(rows []model.MetricPoint) { expect(len(rows)); sink.metrics(rows) },
			logs:     func(rows []model.LogRecord) { expect(len(rows)); sink.logs(rows) },
			profiles: func(rows []model.ProfileSample) { expect(len(rows)); sink.profiles(rows) },
		})
		if err != nil {
			return fmt.Errorf("read write-ahead log %s: %w", file.path, err)
		}
		last = max(last, file.first, file.last)
		w.mu.Lock()
		file.unread = false
		w.deleteSettled()
		w.mu.Unlock()
	}

	// Starting from the clock keeps the numbers unique even if all files are gone. The factor
	// leaves room for a billion rows per second.
	w.mu.Lock()
	w.nextRow = max(uint64(time.Now().Unix())<<30, last+1)
	w.mu.Unlock()

	w.wg.Add(1)
	go w.run()
	return nil
}

func (w *WAL) run() {
	defer w.wg.Done()
	tick := time.NewTicker(walTick)
	defer tick.Stop()
	var syncTick <-chan time.Time
	if w.opts.SyncInterval > 0 {
		t := time.NewTicker(w.opts.SyncInterval)
		defer t.Stop()
		syncTick = t.C
	}
	var flushedAt time.Time
	for {
		select {
		case <-w.stopCh:
			return
		case <-syncTick:
			w.sync()
		case now := <-tick.C:
			w.mu.Lock()
			if f := w.active(); f != nil && now.Sub(f.createdAt) >= walFileAge {
				w.finishActive()
			}
			w.deleteSettled()
			w.mu.Unlock()
		case <-w.pressure:
			if w.opts.Flush != nil && time.Since(flushedAt) >= walTick {
				w.opts.Flush()
				flushedAt = time.Now()
			}
		}
	}
}

// LogSpans appends spans to the log and numbers them. If that fails they are accepted all the same,
// without protection, as the buffers in memory still hold them.
func (w *WAL) LogSpans(spans []model.Span) {
	if w == nil || w.opts.ReplayOnly || len(spans) == 0 {
		return
	}
	first := appendWALRows(w, walSpans, spans)
	for i := range spans {
		if first != 0 {
			spans[i].WALRow = first + uint64(i)
		}
	}
}

// LogMetrics is LogSpans for metric points.
func (w *WAL) LogMetrics(points []model.MetricPoint) {
	if w == nil || w.opts.ReplayOnly || len(points) == 0 {
		return
	}
	first := appendWALRows(w, walMetrics, points)
	for i := range points {
		if first != 0 {
			points[i].WALRow = first + uint64(i)
		}
	}
}

// LogRecords is LogSpans for log records.
func (w *WAL) LogRecords(records []model.LogRecord) {
	if w == nil || w.opts.ReplayOnly || len(records) == 0 {
		return
	}
	first := appendWALRows(w, walLogs, records)
	for i := range records {
		if first != 0 {
			records[i].WALRow = first + uint64(i)
		}
	}
}

// LogProfiles is LogSpans for profile samples.
func (w *WAL) LogProfiles(samples []model.ProfileSample) {
	if w == nil || w.opts.ReplayOnly || len(samples) == 0 {
		return
	}
	first := appendWALRows(w, walProfiles, samples)
	for i := range samples {
		if first != 0 {
			samples[i].WALRow = first + uint64(i)
		}
	}
}

// appendWALRows returns the number of the first row, or zero if the rows were not logged.
func appendWALRows[T any](w *WAL, kind byte, rows []T) uint64 {
	var buf bytes.Buffer
	buf.Write(make([]byte, walRecordHeader))
	err := gob.NewEncoder(&buf).Encode(rows)
	if err != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.unlogged(len(rows), err)
		return 0
	}
	first, record := w.appendRecord(kind, len(rows), buf.Bytes())
	if first != 0 && w.opts.SyncInterval == 0 {
		w.syncTo(record)
	}
	return first
}

// appendRecord writes a record whose header is still to be filled in. It returns the number of the
// first row and the value of w.written.
func (w *WAL) appendRecord(kind byte, rows int, rec []byte) (first, record uint64) {
	body := rec[walRecordHeader:]
	bodySum := crc32.Checksum(body, walChecksum)
	size := int64(len(rec))

	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	switch {
	case w.closed || w.nextRow == 0:
		w.unlogged(rows, errors.New("it is not open"))
		return 0, 0
	case now.Before(w.retryAt):
		w.stats.RowsUnlogged += uint64(rows)
		return 0, 0
	case w.bytes+size+int64(len(walMagic)) > w.opts.MaxBytes:
		w.signalPressure()
		w.unlogged(rows, fmt.Errorf("it is full (%d MiB)", w.opts.MaxBytes>>20))
		return 0, 0
	}
	if f := w.active(); f != nil && f.size+size > w.fileLimit() {
		w.finishActive()
	}
	if w.active() == nil {
		if err := w.startFile(now); err != nil {
			w.failed(rows, err)
			return 0, 0
		}
	}

	f := w.active()
	first = w.nextRow
	binary.LittleEndian.PutUint32(rec[0:], uint32(len(body)))
	rec[8] = kind
	binary.LittleEndian.PutUint64(rec[9:], first)
	binary.LittleEndian.PutUint32(rec[17:], uint32(rows))
	binary.LittleEndian.PutUint32(rec[4:], crc32.Update(bodySum, walChecksum, rec[8:walRecordHeader]))
	n, err := f.file.Write(rec)
	f.size += int64(n)
	w.bytes += int64(n)
	w.nextRow += uint64(rows) // even if it failed: the record may be complete all the same
	if err != nil {
		w.finishActive() // nothing can be read after a damaged record
		w.failed(rows, err)
		return 0, 0
	}
	f.last = w.nextRow - 1
	f.pending += rows
	w.written++
	if w.bytes > w.opts.MaxBytes/2 {
		w.signalPressure()
	}
	return first, w.written
}

func (w *WAL) fileLimit() int64 {
	return min(max(w.opts.MaxBytes/8, minWALFileBytes), maxWALFileBytes)
}

func (w *WAL) signalPressure() {
	select {
	case w.pressure <- struct{}{}:
	default:
	}
}

// failed notes a write error. w.mu must be held, as for all of the following.
func (w *WAL) failed(rows int, err error) {
	w.stats.WriteErrors++
	w.retryAt = time.Now().Add(walRetryDelay)
	w.unlogged(rows, err)
}

func (w *WAL) unlogged(rows int, err error) {
	w.stats.RowsUnlogged += uint64(rows)
	if now := time.Now(); now.Sub(w.loggedAt) >= memoryLogInterval {
		w.loggedAt = now
		log.Printf("ingest: accepting data without the write-ahead log, a crash would lose it (%d rows so far): %v", w.stats.RowsUnlogged, err)
	}
}

func (w *WAL) active() *walFile {
	if n := len(w.files); n > 0 && w.files[n-1].file != nil {
		return w.files[n-1]
	}
	return nil
}

func (w *WAL) startFile(now time.Time) error {
	path := filepath.Join(w.dir, fmt.Sprintf("%020d%s", w.nextRow, walSuffix))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		w.nextRow++ // in case the name is taken
		return err
	}
	if _, err := f.WriteString(walMagic); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		w.nextRow++
		return err
	}
	if w.opts.SyncInterval >= 0 {
		storage.SyncDir(w.dir)
	}
	size := int64(len(walMagic))
	w.files = append(w.files, &walFile{path: path, first: w.nextRow, last: w.nextRow, size: size, createdAt: now, file: f})
	w.bytes += size
	return nil
}

// finishActive closes the open file. The next record starts a new one.
func (w *WAL) finishActive() {
	f := w.active()
	if f == nil {
		return
	}
	if w.opts.SyncInterval >= 0 && f.pending > 0 {
		if err := f.file.Sync(); err != nil {
			w.syncFailed(err)
		}
	}
	_ = f.file.Close()
	f.file = nil
}

func (w *WAL) syncFailed(err error) {
	w.stats.WriteErrors++
	log.Printf("ingest: syncing the write-ahead log failed, a power failure could lose data: %v", err)
}

// sync forces all records written so far to disk.
func (w *WAL) sync() {
	w.mu.Lock()
	record := w.written
	w.mu.Unlock()
	w.syncTo(record)
}

// syncTo returns once the record with that count is on disk. One sync serves all callers that
// waited for the one before.
func (w *WAL) syncTo(record uint64) {
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	if w.synced >= record {
		return
	}
	w.mu.Lock()
	covered := w.written
	var file *os.File
	if f := w.active(); f != nil {
		file = f.file
	}
	w.mu.Unlock()
	// Files are synced before they are closed, so there is only the open one to care for.
	if file != nil {
		if err := file.Sync(); err != nil && !errors.Is(err, os.ErrClosed) {
			w.mu.Lock()
			w.syncFailed(err)
			w.mu.Unlock()
			return
		}
	}
	w.synced = covered
}

// Settle marks rows as written to a segment or dropped.
func (w *WAL) Settle(rows []uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var file *walFile
	for _, row := range rows {
		if file == nil || row < file.first || row > file.last {
			i := sort.Search(len(w.files), func(i int) bool { return w.files[i].last >= row })
			if i == len(w.files) || w.files[i].first > row {
				file = nil
				continue
			}
			file = w.files[i]
		}
		file.pending--
	}
	w.deleteSettled()
}

// OldestRow returns the number of the oldest row that may be in the log.
func (w *WAL) OldestRow() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.files) > 0 {
		return w.files[0].first
	}
	return w.nextRow
}

// deleteSettled deletes the files that nothing is appended to and whose rows are all settled.
func (w *WAL) deleteSettled() {
	kept := w.files[:0]
	for _, f := range w.files {
		if f.file == nil && !f.unread && f.pending <= 0 {
			err := os.Remove(f.path)
			if err == nil || errors.Is(err, fs.ErrNotExist) {
				w.bytes -= f.size
				continue
			}
			// The next call tries again.
		}
		kept = append(kept, f)
	}
	clear(w.files[len(kept):])
	w.files = kept
}

// Stats returns the current state, or nil for a nil WAL.
func (w *WAL) Stats() *WALStats {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	stats := w.stats
	stats.Files, stats.Bytes = len(w.files), w.bytes
	return &stats
}

// Close ends the log. Rows not settled by then are replayed by the next process.
func (w *WAL) Close() {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.closed = true
	w.mu.Unlock()
	close(w.stopCh)
	w.wg.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.finishActive()
	w.deleteSettled()
}
