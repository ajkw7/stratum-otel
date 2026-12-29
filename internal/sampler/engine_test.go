package sampler

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
)

func TestTailSamplerPolicies(t *testing.T) {
	var mu sync.Mutex
	var kept [][]model.Span

	cfg := config.SamplerConfig{
		DecisionWait:       40 * time.Millisecond,
		DecisionTick:       15 * time.Millisecond,
		MaxBufferedTraces:  1000,
		ErrorPolicy:        true,
		LatencyThresholdMs: 500,
		ProbabilisticRate:  0.0,
		AttributeRules: []config.AttributeRule{
			{Name: "vip", Service: "checkout", Key: "user.tier", Value: "vip"},
		},
	}

	eng := NewEngine(cfg, func(spans []model.Span) {
		mu.Lock()
		kept = append(kept, spans)
		mu.Unlock()
	})
	eng.Start()
	defer eng.Close()

	// Trace 1: root OK + child ERROR -> whole trace must be kept with policy "error".
	eng.Ingest([]model.Span{
		{TraceID: "t-err", SpanID: "s1", ServiceName: "api", StartTimeUnixNano: 0, EndTimeUnixNano: 50e6, StatusCode: "OK"},
		{TraceID: "t-err", SpanID: "s2", ServiceName: "db", StartTimeUnixNano: 10e6, EndTimeUnixNano: 40e6, StatusCode: "ERROR"},
	})
	// Trace 2: slow trace -> kept with policy "latency".
	eng.Ingest([]model.Span{
		{TraceID: "t-slow", SpanID: "s3", ServiceName: "api", StartTimeUnixNano: 0, EndTimeUnixNano: 650e6, StatusCode: "OK"},
	})
	// Trace 3: VIP attribute match -> kept with policy "attr:vip".
	eng.Ingest([]model.Span{
		{TraceID: "t-vip", SpanID: "s4", ServiceName: "checkout", StartTimeUnixNano: 0, EndTimeUnixNano: 20e6, StatusCode: "OK", SpanAttrs: map[string]string{"user.tier": "vip"}},
	})
	// Trace 4: fast OK non-matching trace -> dropped.
	eng.Ingest([]model.Span{
		{TraceID: "t-drop", SpanID: "s5", ServiceName: "api", StartTimeUnixNano: 0, EndTimeUnixNano: 20e6, StatusCode: "OK"},
	})

	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(kept) != 3 {
		t.Fatalf("expected 3 kept traces, got %d", len(kept))
	}
	policies := map[string]string{}
	for _, tr := range kept {
		policies[tr[0].TraceID] = tr[0].SamplingPolicy
	}
	if policies["t-err"] != "error" || policies["t-slow"] != "latency" || policies["t-vip"] != "attr:vip" {
		t.Fatalf("unexpected policies: %+v", policies)
	}
	stats := eng.Stats()
	if stats.TracesDropped != 1 || stats.TracesKept != 3 || stats.TracesEvaluated != 4 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestLateSpansFollowTheirTrace(t *testing.T) {
	var kept []model.Span
	eng := NewEngine(config.SamplerConfig{DecisionWait: time.Hour, ErrorPolicy: true}, func(spans []model.Span) {
		kept = append(kept, spans...)
	})
	eng.maxDecisions = 2

	eng.Ingest([]model.Span{{TraceID: "bad", SpanID: "b1", StatusCode: "ERROR"}, {TraceID: "good", SpanID: "g1", StatusCode: "OK"}})
	eng.FlushAll()
	eng.Ingest([]model.Span{{TraceID: "bad", SpanID: "b2", StatusCode: "OK"}, {TraceID: "good", SpanID: "g2", StatusCode: "ERROR"}})
	eng.FlushAll()

	if len(kept) != 2 || kept[1].SpanID != "b2" || kept[1].SamplingPolicy != "error" {
		t.Fatalf("want both spans of the kept trace only, got %+v", kept)
	}
	st := eng.Stats()
	if st.LateSpans != 2 || st.TracesReceived != 2 || st.TracesEvaluated != 2 || st.SpansKept != 2 || st.SpansDropped != 2 {
		t.Fatalf("unexpected stats: %+v", st)
	}

	// A third decision pushes out the least recently used one, "bad" having been used first.
	eng.Ingest([]model.Span{{TraceID: "other", SpanID: "o1"}})
	eng.FlushAll()
	eng.Ingest([]model.Span{{TraceID: "bad", SpanID: "b3"}})
	if st := eng.Stats(); st.RememberedDecisions != 2 || st.ActiveBufferedTraces != 1 {
		t.Fatalf("decisions are not bounded: %+v", st)
	}
}

func TestBufferedBytesFollowUndecidedTraces(t *testing.T) {
	eng := NewEngine(config.SamplerConfig{DecisionWait: time.Hour, MaxBufferedTraces: 1, ProbabilisticRate: 1}, nil)
	a := model.Span{TraceID: "a", SpanID: "1", SpanAttrs: map[string]string{"k": "v"}}
	b := model.Span{TraceID: "b", SpanID: "1"}
	eng.Ingest([]model.Span{a, a})
	if got, want := eng.BufferedBytes(), 2*a.ApproxBytes(); got != want {
		t.Errorf("got %d, want %d", got, want)
	}
	time.Sleep(time.Millisecond)
	eng.Ingest([]model.Span{b}) // pushes a out
	if got, want := eng.BufferedBytes(), b.ApproxBytes(); got != want {
		t.Errorf("after an early decision: got %d, want %d", got, want)
	}
	eng.FlushAll()
	if got := eng.BufferedBytes(); got != 0 {
		t.Errorf("after all decisions: got %d", got)
	}
}

func TestTheOldestTraceIsDecidedWhenFull(t *testing.T) {
	const limit, extra = 50000, 5000
	var kept []string
	eng := NewEngine(config.SamplerConfig{DecisionWait: time.Hour, MaxBufferedTraces: limit, ProbabilisticRate: 1}, func(spans []model.Span) {
		kept = append(kept, spans[0].TraceID)
	})
	ingest := func(from, to int) {
		for i := from; i < to; i++ {
			eng.Ingest([]model.Span{{TraceID: fmt.Sprintf("t%d", i), SpanID: "s"}})
		}
	}
	ingest(0, limit)
	start := time.Now()
	ingest(limit, limit+extra)
	if took := time.Since(start); took > 2*time.Second { // searching all traces for the oldest takes longer
		t.Errorf("%d traces above the limit took %v", extra, took)
	}
	if len(kept) != extra {
		t.Fatalf("%d traces were decided", len(kept))
	}
	for i, id := range kept {
		if id != fmt.Sprintf("t%d", i) {
			t.Fatalf("decision %d was about %s", i, id)
		}
	}
	eng.EvaluateExpired(time.Now().Add(2 * time.Hour))
	if len(eng.traces) != 0 || eng.traceOrder.Len() != 0 {
		t.Errorf("%d traces and %d places are left", len(eng.traces), eng.traceOrder.Len())
	}
}
