package sampler

import (
	"testing"
	"time"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/model"
)

func TestFractionalRateLimitKeepsTraces(t *testing.T) {
	const seconds = 100
	for _, rate := range []float64{0.05, 0.2, 0.5, 0.9} {
		p := NewPolicySet(config.SamplerConfig{RateLimitPerSec: rate})
		start := p.lastRefill
		kept := 0
		for at := time.Duration(0); at < seconds*time.Second; at += 10 * time.Millisecond {
			if p.allowRateLimit(start.Add(at)) {
				kept++
			}
		}
		// The bucket starts with one token, and part of a refill is lost when it is full.
		if want := rate * seconds; float64(kept) < want-2 || float64(kept) > want+1 {
			t.Errorf("limit %v kept %d traces in %d s, want about %v", rate, kept, seconds, want)
		}
	}

	p := NewPolicySet(config.SamplerConfig{ErrorPolicy: true, RateLimitPerSec: 0.5})
	if keep, policy := p.Evaluate([]model.Span{{TraceID: "t", StatusCode: "ERROR"}}); !keep || policy != "error" {
		t.Errorf("the first error trace under a limit of 0.5 got keep=%v, policy %q", keep, policy)
	}
}

func TestRateLimitBurst(t *testing.T) {
	for _, tc := range []struct {
		rate  float64
		burst int
	}{{0.5, 1}, {1, 1}, {1.5, 1}, {2, 2}, {5, 5}} {
		p := NewPolicySet(config.SamplerConfig{RateLimitPerSec: tc.rate})
		// A new bucket is full, and a long idle time does not fill it further.
		for _, idle := range []time.Duration{0, time.Hour} {
			now := p.lastRefill.Add(idle)
			kept := 0
			for range 20 {
				if p.allowRateLimit(now) {
					kept++
				}
			}
			if kept != tc.burst {
				t.Errorf("limit %v kept %d traces at once after %v, want %d", tc.rate, kept, idle, tc.burst)
			}
		}
	}
}
