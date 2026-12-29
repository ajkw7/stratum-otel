package ingest

import (
	"log"
	"math"
	"time"

	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/sampler"
	"github.com/stratum-otel/collector/internal/storage"
)

// lateSpanWindow is how much older than the replayed spans the kept part of their traces is looked
// for.
const lateSpanWindow = 15 * time.Minute

// Recover starts wal and hands the rows left by a crash to eng and store, except those that are in
// a segment already. Sampling decisions are made again, but a trace of which a part was written
// stays kept. Traces are decided early while eng holds more than maxBuffered bytes.
func Recover(wal *WAL, store *storage.Store, eng *sampler.Engine, maxBuffered int64) error {
	written, last := store.WrittenRows()

	ids := make(map[string]struct{})
	oldest := int64(math.MaxInt64)
	err := wal.scan(written, func(spans []model.Span) {
		for _, sp := range spans {
			ids[sp.TraceID] = struct{}{}
			oldest = min(oldest, sp.StartTimeUnixNano)
		}
	})
	if err != nil {
		return err
	}
	if len(ids) > 0 {
		kept, err := store.QuerySpans(storage.SpanFilter{TraceIDs: ids, StartNs: max(oldest-int64(lateSpanWindow), 0)})
		if err != nil {
			return err
		}
		for _, sp := range kept {
			eng.RememberKept(sp.TraceID, sp.SamplingPolicy)
		}
	}

	err = wal.Replay(written, last, walSink{spans: func(spans []model.Span) {
		eng.Ingest(spans)
		if eng.BufferedBytes() > maxBuffered {
			eng.FlushAll()
		}
	}, metrics: store.AppendMetrics, logs: store.AppendLogs, profiles: store.AppendProfiles})
	if err != nil {
		return err
	}
	if n := wal.Stats().RowsReplayed; n > 0 {
		log.Printf("ingest: recovered %d rows from the write-ahead log", n)
	}
	return nil
}
