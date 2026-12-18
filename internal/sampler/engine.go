package sampler

import (
	"sync"
	"time"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
)

// OnKeepFunc receives complete traces retained by the tail-based sampler.
type OnKeepFunc func(spans []model.Span)

// Stats exposes live tail-sampling funnel counters and active configuration.
type Stats struct {
	TracesReceived       uint64               `json:"traces_received"`
	TracesEvaluated      uint64               `json:"traces_evaluated"`
	TracesKept           uint64               `json:"traces_kept"`
	TracesDropped        uint64               `json:"traces_dropped"`
	SpansReceived        uint64               `json:"spans_received"`
	SpansKept            uint64               `json:"spans_kept"`
	SpansDropped         uint64               `json:"spans_dropped"`
	ActiveBufferedTraces int                  `json:"active_buffered_traces"`
	PolicyHits           map[string]uint64    `json:"policy_hits"`
	Config               config.SamplerConfig `json:"config"`
}

type traceBuffer struct {
	traceID     string
	spans       []model.Span
	firstSeen   time.Time
	lastUpdated time.Time
}

// Engine buffers incoming spans by trace ID and evaluates them after DecisionWait.
type Engine struct {
	mu       sync.Mutex
	policies *PolicySet
	cfg      config.SamplerConfig
	onKeep   OnKeepFunc
	traces   map[string]*traceBuffer

	tracesReceived  uint64
	tracesEvaluated uint64
	tracesKept      uint64
	tracesDropped   uint64
	spansReceived   uint64
	spansKept       uint64
	spansDropped    uint64
	policyHits      map[string]uint64

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// NewEngine creates a new tail-sampling Engine. Call Start() to begin background evaluation.
func NewEngine(cfg config.SamplerConfig, onKeep OnKeepFunc) *Engine {
	if cfg.DecisionWait <= 0 {
		cfg.DecisionWait = 3 * time.Second
	}
	if cfg.DecisionTick <= 0 {
		cfg.DecisionTick = 250 * time.Millisecond
	}
	if cfg.MaxBufferedTraces <= 0 {
		cfg.MaxBufferedTraces = 50000
	}
	return &Engine{
		policies:   NewPolicySet(cfg),
		cfg:        cfg,
		onKeep:     onKeep,
		traces:     make(map[string]*traceBuffer),
		policyHits: make(map[string]uint64),
		stopCh:     make(chan struct{}),
	}
}

// Start runs the periodic background decision loop.
func (e *Engine) Start() {
	e.mu.Lock()
	tick := e.cfg.DecisionTick
	e.mu.Unlock()

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(tick)
		defer ticker.Stop()
		for {
			select {
			case <-e.stopCh:
				return
			case <-ticker.C:
				e.EvaluateExpired(time.Now())
			}
		}
	}()
}

// Close stops the background loop and flushes all buffered traces immediately.
func (e *Engine) Close() {
	e.stopOnce.Do(func() {
		close(e.stopCh)
	})
	e.wg.Wait()
	e.FlushAll()
}

// Ingest buffers spans grouped by trace ID, evicting the oldest trace if capacity is exceeded.
func (e *Engine) Ingest(spans []model.Span) {
	if len(spans) == 0 {
		return
	}
	now := time.Now()
	var evicted []*traceBuffer

	e.mu.Lock()
	e.spansReceived += uint64(len(spans))
	for _, sp := range spans {
		if sp.TraceID == "" {
			continue
		}
		buf, ok := e.traces[sp.TraceID]
		if !ok {
			buf = &traceBuffer{
				traceID:     sp.TraceID,
				firstSeen:   now,
				lastUpdated: now,
			}
			e.traces[sp.TraceID] = buf
			e.tracesReceived++
		}
		buf.spans = append(buf.spans, sp)
		buf.lastUpdated = now
	}

	for len(e.traces) > e.cfg.MaxBufferedTraces {
		var oldest *traceBuffer
		for _, buf := range e.traces {
			if oldest == nil || buf.firstSeen.Before(oldest.firstSeen) {
				oldest = buf
			}
		}
		if oldest == nil {
			break
		}
		delete(e.traces, oldest.traceID)
		evicted = append(evicted, oldest)
	}
	e.mu.Unlock()

	for _, buf := range evicted {
		e.decide(buf)
	}
}

// EvaluateExpired evaluates all traces that have waited at least DecisionWait.
func (e *Engine) EvaluateExpired(now time.Time) {
	var expired []*traceBuffer

	e.mu.Lock()
	wait := e.cfg.DecisionWait
	for id, buf := range e.traces {
		if now.Sub(buf.firstSeen) >= wait {
			delete(e.traces, id)
			expired = append(expired, buf)
		}
	}
	e.mu.Unlock()

	for _, buf := range expired {
		e.decide(buf)
	}
}

// FlushAll immediately evaluates all currently buffered traces.
func (e *Engine) FlushAll() int {
	var all []*traceBuffer

	e.mu.Lock()
	for id, buf := range e.traces {
		all = append(all, buf)
		delete(e.traces, id)
	}
	e.mu.Unlock()

	for _, buf := range all {
		e.decide(buf)
	}
	return len(all)
}

// UpdatePolicies hot-reloads the sampling policy configuration.
func (e *Engine) UpdatePolicies(cfg config.SamplerConfig) {
	if cfg.DecisionWait <= 0 {
		cfg.DecisionWait = 3 * time.Second
	}
	if cfg.DecisionTick <= 0 {
		cfg.DecisionTick = 250 * time.Millisecond
	}
	if cfg.MaxBufferedTraces <= 0 {
		cfg.MaxBufferedTraces = 50000
	}
	if cfg.ProbabilisticRate < 0 {
		cfg.ProbabilisticRate = 0
	}
	if cfg.ProbabilisticRate > 1 {
		cfg.ProbabilisticRate = 1
	}

	e.mu.Lock()
	e.cfg = cfg
	e.policies = NewPolicySet(cfg)
	e.mu.Unlock()
}

// Stats returns a snapshot of sampling metrics and active policies.
func (e *Engine) Stats() Stats {
	e.mu.Lock()
	defer e.mu.Unlock()

	hits := make(map[string]uint64, len(e.policyHits))
	for k, v := range e.policyHits {
		hits[k] = v
	}
	return Stats{
		TracesReceived:       e.tracesReceived,
		TracesEvaluated:      e.tracesEvaluated,
		TracesKept:           e.tracesKept,
		TracesDropped:        e.tracesDropped,
		SpansReceived:        e.spansReceived,
		SpansKept:            e.spansKept,
		SpansDropped:         e.spansDropped,
		ActiveBufferedTraces: len(e.traces),
		PolicyHits:           hits,
		Config:               e.cfg,
	}
}

func (e *Engine) decide(buf *traceBuffer) {
	e.mu.Lock()
	ps := e.policies
	e.mu.Unlock()

	keep, policyName := ps.Evaluate(buf.spans)

	e.mu.Lock()
	e.tracesEvaluated++
	if keep {
		e.tracesKept++
		e.spansKept += uint64(len(buf.spans))
		e.policyHits[policyName]++
	} else {
		e.tracesDropped++
		e.spansDropped += uint64(len(buf.spans))
		if policyName == "rate_limited" {
			e.policyHits["rate_limited"]++
		}
	}
	e.mu.Unlock()

	if keep && e.onKeep != nil {
		for i := range buf.spans {
			buf.spans[i].SamplingPolicy = policyName
		}
		e.onKeep(buf.spans)
	}
}
