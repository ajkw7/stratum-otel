package sampler

import (
	"container/list"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
)

// OnKeepFunc receives complete traces retained by the tail-based sampler.
type OnKeepFunc func(spans []model.Span)

// OnDrop sets a function that receives the spans that are not retained. Call it before spans are
// ingested.
func (e *Engine) OnDrop(onDrop func(spans []model.Span)) {
	e.onDrop = onDrop
}

// Stats exposes live tail-sampling funnel counters and active configuration.
type Stats struct {
	TracesReceived       uint64               `json:"traces_received"`
	TracesEvaluated      uint64               `json:"traces_evaluated"`
	TracesKept           uint64               `json:"traces_kept"`
	TracesDropped        uint64               `json:"traces_dropped"`
	SpansReceived        uint64               `json:"spans_received"`
	SpansKept            uint64               `json:"spans_kept"`
	SpansDropped         uint64               `json:"spans_dropped"`
	LateSpans            uint64               `json:"late_spans"` // arrived after their trace was decided
	RememberedDecisions  int                  `json:"remembered_decisions"`
	ActiveBufferedTraces int                  `json:"active_buffered_traces"`
	PolicyHits           map[string]uint64    `json:"policy_hits"`
	Config               config.SamplerConfig `json:"config"`
}

type traceBuffer struct {
	traceID     string
	spans       []model.Span
	firstSeen   time.Time
	lastUpdated time.Time
	order       *list.Element // its place in Engine.traceOrder
}

// maxDecisions bounds how many past decisions are remembered. Beyond it the least recently used
// are forgotten, and further spans of those traces are sampled as a new trace.
const maxDecisions = 100000

type decision struct {
	traceID string
	keep    bool
	policy  string
}

// Engine buffers incoming spans by trace ID and evaluates them after DecisionWait.
type Engine struct {
	mu       sync.Mutex
	policies *PolicySet
	cfg      config.SamplerConfig
	onKeep   OnKeepFunc
	onDrop   OnKeepFunc // may be nil
	traces   map[string]*traceBuffer
	// traceOrder holds the *traceBuffer of all traces, oldest first.
	traceOrder *list.List

	decisions     map[string]*list.Element // of decision, by trace ID
	decisionOrder *list.List               // most recently used first
	maxDecisions  int
	lateSpans     uint64

	tracesReceived  uint64
	tracesEvaluated uint64
	tracesKept      uint64
	tracesDropped   uint64
	spansReceived   uint64
	spansKept       uint64
	spansDropped    uint64
	policyHits      map[string]uint64

	bufferedBytes atomic.Int64 // of the spans in traces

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
		traceOrder: list.New(),
		policyHits: make(map[string]uint64),
		stopCh:     make(chan struct{}),

		decisions:     make(map[string]*list.Element),
		decisionOrder: list.New(),
		maxDecisions:  maxDecisions,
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

// Ingest buffers spans grouped by trace ID, deciding the oldest trace early if capacity is
// exceeded. Spans of a trace that was already decided follow that decision at once.
func (e *Engine) Ingest(spans []model.Span) {
	if len(spans) == 0 {
		return
	}
	now := time.Now()
	var kept, dropped [][]model.Span
	var single []model.Span // dropped on their own
	late := make(map[string][]model.Span)

	e.mu.Lock()
	e.spansReceived += uint64(len(spans))
	for _, sp := range spans {
		if sp.TraceID == "" {
			single = append(single, sp)
			continue
		}
		buf, ok := e.traces[sp.TraceID]
		if !ok {
			if el, decided := e.decisions[sp.TraceID]; decided {
				e.decisionOrder.MoveToFront(el)
				e.lateSpans++
				if d := el.Value.(decision); d.keep {
					e.spansKept++
					sp.SamplingPolicy = d.policy
					late[sp.TraceID] = append(late[sp.TraceID], sp)
				} else {
					e.spansDropped++
					single = append(single, sp)
				}
				continue
			}
			buf = &traceBuffer{
				traceID:     sp.TraceID,
				firstSeen:   now,
				lastUpdated: now,
			}
			buf.order = e.traceOrder.PushBack(buf)
			e.traces[sp.TraceID] = buf
			e.tracesReceived++
		}
		buf.spans = append(buf.spans, sp)
		e.bufferedBytes.Add(sp.ApproxBytes())
		buf.lastUpdated = now
	}

	for len(e.traces) > e.cfg.MaxBufferedTraces {
		oldest := e.traceOrder.Front().Value.(*traceBuffer)
		kept, dropped = e.decideLocked(oldest, kept, dropped)
	}
	e.mu.Unlock()

	for _, spans := range late {
		kept = append(kept, spans)
	}
	if len(single) > 0 {
		dropped = append(dropped, single)
	}
	e.deliver(kept, dropped)
}

// EvaluateExpired evaluates all traces that have waited at least DecisionWait.
func (e *Engine) EvaluateExpired(now time.Time) {
	var kept, dropped [][]model.Span

	e.mu.Lock()
	wait := e.cfg.DecisionWait
	for _, buf := range e.traces {
		if now.Sub(buf.firstSeen) >= wait {
			kept, dropped = e.decideLocked(buf, kept, dropped)
		}
	}
	e.mu.Unlock()

	e.deliver(kept, dropped)
}

// FlushAll immediately evaluates all currently buffered traces.
func (e *Engine) FlushAll() int {
	var kept, dropped [][]model.Span

	e.mu.Lock()
	n := len(e.traces)
	for _, buf := range e.traces {
		kept, dropped = e.decideLocked(buf, kept, dropped)
	}
	e.mu.Unlock()

	e.deliver(kept, dropped)
	return n
}

// RememberKept makes further spans of a trace follow the decision to keep it, which was made by an
// earlier process under the given policy.
func (e *Engine) RememberKept(traceID, policy string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, known := e.decisions[traceID]; !known {
		e.rememberLocked(decision{traceID, true, policy})
	}
}

// BufferedBytes estimates the memory held by undecided traces.
func (e *Engine) BufferedBytes() int64 {
	return e.bufferedBytes.Load()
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
		LateSpans:            e.lateSpans,
		RememberedDecisions:  len(e.decisions),
		ActiveBufferedTraces: len(e.traces),
		PolicyHits:           hits,
		Config:               e.cfg,
	}
}

// decideLocked evaluates buf, moves it from the buffer to the remembered decisions, and appends
// its spans to kept or dropped. e.mu must be held, so that no span can arrive
// between the two.
func (e *Engine) decideLocked(buf *traceBuffer, kept, dropped [][]model.Span) (k, d [][]model.Span) {
	keep, policyName := e.policies.Evaluate(buf.spans)

	delete(e.traces, buf.traceID)
	e.traceOrder.Remove(buf.order)
	e.bufferedBytes.Add(-model.ApproxBytes(buf.spans))
	e.rememberLocked(decision{buf.traceID, keep, policyName})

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
	if !keep {
		return kept, append(dropped, buf.spans)
	}
	for i := range buf.spans {
		buf.spans[i].SamplingPolicy = policyName
	}
	return append(kept, buf.spans), dropped
}

// rememberLocked adds a decision, forgetting the oldest one if there are too many. e.mu must be
// held.
func (e *Engine) rememberLocked(d decision) {
	e.decisions[d.traceID] = e.decisionOrder.PushFront(d)
	if e.decisionOrder.Len() > e.maxDecisions {
		delete(e.decisions, e.decisionOrder.Remove(e.decisionOrder.Back()).(decision).traceID)
	}
}

func (e *Engine) deliver(kept, dropped [][]model.Span) {
	if e.onDrop != nil {
		for _, spans := range dropped {
			e.onDrop(spans)
		}
	}
	if e.onKeep == nil {
		return
	}
	for _, spans := range kept {
		e.onKeep(spans)
	}
}
