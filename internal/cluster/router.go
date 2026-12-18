package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/stratum-otel/collector/internal/model"
)

// ForwardHeader prevents infinite forwarding loops between cluster peers.
const ForwardHeader = "X-Stratum-Forwarded"

// SpanSink consumes spans assigned to the local node (typically sampler.Engine.Ingest).
type SpanSink func(spans []model.Span)

// SpanRouter routes ingested spans by trace ID to their consistent-hash ring owner.
type SpanRouter struct {
	manager    *Manager
	localSink  SpanSink
	httpClient *http.Client
}

// NewSpanRouter creates a SpanRouter backed by the given cluster Manager and local SpanSink.
func NewSpanRouter(manager *Manager, localSink SpanSink) *SpanRouter {
	return &SpanRouter{
		manager:   manager,
		localSink: localSink,
		httpClient: &http.Client{
			Timeout: 3 * time.Second,
		},
	}
}

// Route partitions spans by trace ID owner and delivers them locally or forwards to peers.
func (r *SpanRouter) Route(ctx context.Context, spans []model.Span) {
	if len(spans) == 0 {
		return
	}

	selfID := r.manager.Self().ID
	var localBatch []model.Span
	remoteBatches := make(map[string]struct {
		addr  string
		spans []model.Span
	})

	for _, sp := range spans {
		owner, ok := r.manager.Ring().Owner(sp.TraceID)
		if !ok || owner.ID == selfID || owner.HTTPAddr == "" {
			localBatch = append(localBatch, sp)
			continue
		}
		entry := remoteBatches[owner.ID]
		entry.addr = owner.HTTPAddr
		entry.spans = append(entry.spans, sp)
		remoteBatches[owner.ID] = entry
	}

	if len(localBatch) > 0 {
		r.manager.RecordLocalSpans(uint64(len(localBatch)))
		r.localSink(localBatch)
	}

	for _, batch := range remoteBatches {
		if err := r.forwardBatch(ctx, batch.addr, batch.spans); err != nil {
			r.manager.RecordForwardError()
			// Fall back to local ingestion so spans are not silently dropped on transient peer issues.
			r.manager.RecordLocalSpans(uint64(len(batch.spans)))
			r.localSink(batch.spans)
			continue
		}
		r.manager.RecordForwardedSpans(uint64(len(batch.spans)))
	}
}

func (r *SpanRouter) forwardBatch(ctx context.Context, peerAddr string, spans []model.Span) error {
	payload, err := json.Marshal(spans)
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, peerAddr+"/internal/v1/forward/traces", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(ForwardHeader, "1")

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return errForwardStatus(resp.StatusCode)
	}
	return nil
}

type errForwardStatus int

func (e errForwardStatus) Error() string {
	return http.StatusText(int(e))
}
