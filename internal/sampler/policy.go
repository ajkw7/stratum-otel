package sampler

import (
	"hash/fnv"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
)

// PolicySet evaluates a complete trace against configured tail-sampling policies.
type PolicySet struct {
	cfg config.SamplerConfig

	rlMu       sync.Mutex
	tokens     float64
	lastRefill time.Time
}

// NewPolicySet constructs a PolicySet from the given SamplerConfig.
func NewPolicySet(cfg config.SamplerConfig) *PolicySet {
	ps := &PolicySet{
		cfg:        cfg,
		lastRefill: time.Now(),
	}
	if cfg.RateLimitPerSec > 0 {
		ps.tokens = ps.maxTokens()
	}
	return ps
}

// Config returns the current SamplerConfig snapshot.
func (p *PolicySet) Config() config.SamplerConfig {
	return p.cfg
}

// Evaluate decides whether to keep a complete trace and returns the matching policy name.
func (p *PolicySet) Evaluate(spans []model.Span) (keep bool, policyName string) {
	if len(spans) == 0 {
		return false, ""
	}

	matchedPolicy := ""

	// 1. Error policy: keep any trace containing an error span or HTTP >= 500.
	if p.cfg.ErrorPolicy {
		for _, sp := range spans {
			if isErrorSpan(sp) {
				matchedPolicy = "error"
				break
			}
		}
	}

	// 2. Latency policy: keep traces whose total span duration exceeds threshold.
	if matchedPolicy == "" && p.cfg.LatencyThresholdMs > 0 {
		durNs := traceDurationNs(spans)
		if durNs >= p.cfg.LatencyThresholdMs*1e6 {
			matchedPolicy = "latency"
		}
	}

	// 3. Attribute / service match rules.
	if matchedPolicy == "" && len(p.cfg.AttributeRules) > 0 {
		for _, rule := range p.cfg.AttributeRules {
			if matchesRule(spans, rule) {
				if strings.TrimSpace(rule.Name) != "" {
					matchedPolicy = "attr:" + strings.TrimSpace(rule.Name)
				} else if rule.Service != "" {
					matchedPolicy = "attr:" + rule.Service
				} else if rule.Key != "" {
					matchedPolicy = "attr:" + rule.Key
				} else {
					matchedPolicy = "attribute"
				}
				break
			}
		}
	}

	// 4. Deterministic probabilistic fallback based on trace ID hash.
	if matchedPolicy == "" && p.cfg.ProbabilisticRate > 0 {
		if p.cfg.ProbabilisticRate >= 1.0 || traceHashRatio(spans[0].TraceID) < p.cfg.ProbabilisticRate {
			matchedPolicy = "probabilistic"
		}
	}

	if matchedPolicy == "" {
		return false, ""
	}

	// 5. Optional rate limiter capping kept traces per second.
	if p.cfg.RateLimitPerSec > 0 && !p.allowRateLimit(time.Now()) {
		return false, "rate_limited"
	}

	return true, matchedPolicy
}

// maxTokens is how many traces may be kept at once. A trace costs a whole token, so with less than
// one a limit below 1 per second would never keep any.
func (p *PolicySet) maxTokens() float64 {
	return math.Max(1, p.cfg.RateLimitPerSec)
}

func (p *PolicySet) allowRateLimit(now time.Time) bool {
	p.rlMu.Lock()
	defer p.rlMu.Unlock()

	elapsed := now.Sub(p.lastRefill).Seconds()
	if elapsed > 0 {
		p.tokens = math.Min(p.maxTokens(), p.tokens+elapsed*p.cfg.RateLimitPerSec)
		p.lastRefill = now
	}
	if p.tokens >= 1.0 {
		p.tokens -= 1.0
		return true
	}
	return false
}

func isErrorSpan(sp model.Span) bool {
	if strings.EqualFold(sp.StatusCode, "ERROR") {
		return true
	}
	if strings.EqualFold(sp.SpanAttrs["error"], "true") {
		return true
	}
	for _, key := range []string{"http.status_code", "http.response.status_code"} {
		if raw, ok := sp.SpanAttrs[key]; ok {
			if code, err := strconv.Atoi(raw); err == nil && code >= 500 {
				return true
			}
		}
	}
	return false
}

func traceDurationNs(spans []model.Span) int64 {
	if len(spans) == 0 {
		return 0
	}
	minStart := spans[0].StartTimeUnixNano
	maxEnd := spans[0].EndTimeUnixNano
	for _, sp := range spans[1:] {
		if sp.StartTimeUnixNano < minStart {
			minStart = sp.StartTimeUnixNano
		}
		if sp.EndTimeUnixNano > maxEnd {
			maxEnd = sp.EndTimeUnixNano
		}
	}
	dur := maxEnd - minStart
	if dur < 0 {
		return 0
	}
	return dur
}

func matchesRule(spans []model.Span, rule config.AttributeRule) bool {
	if rule.Service == "" && rule.Key == "" {
		return false
	}
	for _, sp := range spans {
		if rule.Service != "" && sp.ServiceName != rule.Service {
			continue
		}
		if rule.Key == "" {
			return true
		}
		if val, ok := sp.SpanAttrs[rule.Key]; ok && (rule.Value == "" || val == rule.Value) {
			return true
		}
		if val, ok := sp.ResourceAttrs[rule.Key]; ok && (rule.Value == "" || val == rule.Value) {
			return true
		}
	}
	return false
}

func traceHashRatio(traceID string) float64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(traceID))
	const denom = float64(uint64(1) << 53)
	return float64(h.Sum64()>>11) / denom
}
