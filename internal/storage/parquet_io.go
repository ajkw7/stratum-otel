package storage

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/stratum-otel/collector/internal/model"
)

// tmpSuffix marks files that are not written completely.
const tmpSuffix = ".tmp"

// WriteParquet atomically writes an Arrow RecordBatch to a Parquet file and returns the file size.
// The file has reached the disk, not only the operating system's cache, when it returns. metadata is
// stored in the file's footer.
func WriteParquet(path string, rec arrow.RecordBatch, compression string, metadata map[string]string) (int64, error) {
	if err := mkdirAllSynced(filepath.Dir(path)); err != nil {
		return 0, fmt.Errorf("mkdir parquet dir: %w", err)
	}
	tmpPath := path + tmpSuffix
	f, err := os.Create(tmpPath)
	if err != nil {
		return 0, fmt.Errorf("create temp parquet file: %w", err)
	}

	codec := compress.Codecs.Snappy
	switch compression {
	case "gzip":
		codec = compress.Codecs.Gzip
	case "none", "uncompressed":
		codec = compress.Codecs.Uncompressed
	}
	props := parquet.NewWriterProperties(parquet.WithCompression(codec))
	arrowProps := pqarrow.DefaultWriterProps()

	// The writer would close f, which has to be synced first, so it only gets to see an io.Writer.
	writer, err := pqarrow.NewFileWriter(rec.Schema(), struct{ io.Writer }{f}, props, arrowProps)
	if err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("new parquet file writer: %w", err)
	}

	if err := writer.Write(rec); err != nil {
		_ = writer.Close()
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("write parquet record: %w", err)
	}

	for key, value := range metadata {
		if err := writer.AppendKeyValueMetadata(key, value); err != nil {
			_ = writer.Close()
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return 0, fmt.Errorf("write parquet metadata: %w", err)
		}
	}
	if err := writer.Close(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("close parquet writer: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("sync parquet file: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("close parquet file: %w", err)
	}

	// The rename comes last: an error after it would make the caller write the same rows again.
	info, err := os.Stat(tmpPath)
	if err != nil {
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("stat parquet file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("rename parquet file: %w", err)
	}
	SyncDir(filepath.Dir(path))
	return info.Size(), nil
}

// mkdirAllSynced is os.MkdirAll that also makes the new directories survive a power failure.
func mkdirAllSynced(dir string) error {
	if _, err := os.Stat(dir); err == nil {
		return nil
	}
	parent := filepath.Dir(dir)
	if parent != dir {
		if err := mkdirAllSynced(parent); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	SyncDir(parent)
	return nil
}

// SyncDir makes changes to the entries of dir survive a power failure. It only logs errors, because
// some file systems cannot do this and the data itself is written. Windows has no such call.
func SyncDir(dir string) {
	if runtime.GOOS == "windows" {
		return
	}
	d, err := os.Open(dir)
	if err == nil {
		err = d.Sync()
		_ = d.Close()
	}
	if err != nil {
		log.Printf("storage: new files in %s could be lost in a power failure: %v", dir, err)
	}
}

// ReadParquetSpans reads spans from a Parquet segment file.
func ReadParquetSpans(path string, alloc memory.Allocator) ([]model.Span, error) {
	return readParquet(path, alloc, RecordToSpans)
}

// ReadParquetMetrics reads metric points from a Parquet segment file.
func ReadParquetMetrics(path string, alloc memory.Allocator) ([]model.MetricPoint, error) {
	return readParquet(path, alloc, RecordToMetrics)
}

// ReadParquetLogs reads log records from a Parquet segment file.
func ReadParquetLogs(path string, alloc memory.Allocator) ([]model.LogRecord, error) {
	return readParquet(path, alloc, RecordToLogs)
}

// ReadParquetProfiles reads profile samples from a Parquet segment file.
func ReadParquetProfiles(path string, alloc memory.Allocator) ([]model.ProfileSample, error) {
	return readParquet(path, alloc, RecordToProfiles)
}

// readParquet decodes the rows of a Parquet file, releasing all Arrow allocations before return.
func readParquet[T any](path string, alloc memory.Allocator, decode func(arrow.RecordBatch) []T) ([]T, error) {
	pf, err := file.OpenParquetFile(path, false)
	if err != nil {
		return nil, err
	}
	defer pf.Close()

	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, alloc)
	if err != nil {
		return nil, err
	}

	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		return nil, err
	}
	defer tbl.Release()

	tr := array.NewTableReader(tbl, 1024)
	defer tr.Release()

	var rows []T
	for tr.Next() {
		rows = append(rows, decode(tr.RecordBatch())...)
	}
	return rows, nil
}

// WriteArrowIPC streams Arrow RecordBatches in IPC binary stream format to w.
func WriteArrowIPC(w io.Writer, schema *arrow.Schema, recs []arrow.RecordBatch) error {
	iw := ipc.NewWriter(w, ipc.WithSchema(schema))
	defer iw.Close()
	for _, rec := range recs {
		if err := iw.Write(rec); err != nil {
			return err
		}
	}
	return iw.Close()
}
