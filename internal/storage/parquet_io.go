package storage

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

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

// WriteParquet atomically writes an Arrow RecordBatch to a Parquet file and returns the file size.
func WriteParquet(path string, rec arrow.RecordBatch, compression string) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return 0, fmt.Errorf("mkdir parquet dir: %w", err)
	}
	tmpPath := path + ".tmp"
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

	writer, err := pqarrow.NewFileWriter(rec.Schema(), f, props, arrowProps)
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

	if err := writer.Close(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("close parquet writer: %w", err)
	}
	// pqarrow.FileWriter.Close() closes the underlying file handle.

	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return 0, fmt.Errorf("rename parquet file: %w", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

// ReadParquetSpans reads spans from a Parquet segment file, releasing all Arrow allocations before return.
func ReadParquetSpans(path string, alloc memory.Allocator) ([]model.Span, error) {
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

	var spans []model.Span
	for tr.Next() {
		rec := tr.RecordBatch()
		spans = append(spans, RecordToSpans(rec)...)
	}
	return spans, nil
}

// ReadParquetMetrics reads metric points from a Parquet segment file, releasing all Arrow allocations before return.
func ReadParquetMetrics(path string, alloc memory.Allocator) ([]model.MetricPoint, error) {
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

	var points []model.MetricPoint
	for tr.Next() {
		rec := tr.RecordBatch()
		points = append(points, RecordToMetrics(rec)...)
	}
	return points, nil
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
