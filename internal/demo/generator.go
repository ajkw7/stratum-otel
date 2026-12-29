package demo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	mrand "math/rand"
	"time"

	"github.com/stratum-otel/collector/internal/model"
)

// GenerateTraffic emits realistic multi-service distributed traces, RED/resource metrics, and profile samples.
func GenerateTraffic(
	ctx context.Context,
	traceSink func([]model.Span),
	metricSink func([]model.MetricPoint),
	profileSink func([]model.ProfileSample),
	traceCount int,
	nodeID string,
) (int, int, int) {
	if traceCount <= 0 {
		traceCount = 24
	}
	rng := mrand.New(mrand.NewSource(time.Now().UnixNano()))
	now := time.Now()
	totalSpans := 0
	totalMetrics := 0
	totalProfiles := 0

	endpoints := []struct {
		method string
		path   string
		target string
		op     string
	}{
		{"GET", "/api/v1/catalog", "catalog-svc", "ListProducts"},
		{"POST", "/api/v1/orders", "order-svc", "CreateOrder"},
		{"GET", "/api/v1/users/me", "auth-svc", "GetProfile"},
		{"POST", "/api/v1/checkout", "order-svc", "Checkout"},
	}

	var metricBatch []model.MetricPoint
	var profileBatch []model.ProfileSample

	for i := 0; i < traceCount; i++ {
		if ctx.Err() != nil {
			break
		}
		ep := endpoints[rng.Intn(len(endpoints))]
		traceID := randHex(16)
		rootSpanID := randHex(8)
		injectError := rng.Float64() < 0.16
		injectSlow := !injectError && rng.Float64() < 0.18

		// Spread trace start times over the last 4 minutes for rich charts.
		offset := time.Duration(rng.Intn(240)) * time.Second
		tStart := now.Add(-offset)

		baseDurMs := int64(25 + rng.Intn(110))
		if injectSlow {
			baseDurMs = int64(540 + rng.Intn(720))
		}
		if injectError {
			baseDurMs = int64(90 + rng.Intn(350))
		}

		spans := make([]model.Span, 0, 7)

		// 1. api-gateway root span
		gwEnd := tStart.Add(time.Duration(baseDurMs) * time.Millisecond)
		gwStatus := "OK"
		gwCode := "200"
		gwMsg := ""
		if injectError {
			gwStatus = "ERROR"
			gwCode = "500"
			gwMsg = "downstream service failure"
		}
		spans = append(spans, model.Span{
			TraceID:           traceID,
			SpanID:            rootSpanID,
			ServiceName:       "api-gateway",
			Name:              fmt.Sprintf("%s %s", ep.method, ep.path),
			Kind:              "SERVER",
			StartTimeUnixNano: tStart.UnixNano(),
			EndTimeUnixNano:   gwEnd.UnixNano(),
			DurationNs:        gwEnd.Sub(tStart).Nanoseconds(),
			StatusCode:        gwStatus,
			StatusMessage:     gwMsg,
			ResourceAttrs: map[string]string{
				"service.name":    "api-gateway",
				"deployment.env":  "prod",
				"service.version": "1.8.2",
			},
			SpanAttrs: map[string]string{
				"http.method":      ep.method,
				"http.route":       ep.path,
				"http.status_code": gwCode,
			},
			NodeID: nodeID,
		})

		// 2. auth-svc verify token
		authStart := tStart.Add(time.Duration(2+rng.Intn(6)) * time.Millisecond)
		authDur := time.Duration(8+rng.Intn(18)) * time.Millisecond
		authEnd := authStart.Add(authDur)
		authSpanID := randHex(8)
		spans = append(spans, model.Span{
			TraceID:           traceID,
			SpanID:            authSpanID,
			ParentSpanID:      rootSpanID,
			ServiceName:       "auth-svc",
			Name:              "VerifyJWT",
			Kind:              "SERVER",
			StartTimeUnixNano: authStart.UnixNano(),
			EndTimeUnixNano:   authEnd.UnixNano(),
			DurationNs:        authDur.Nanoseconds(),
			StatusCode:        "OK",
			ResourceAttrs: map[string]string{
				"service.name":    "auth-svc",
				"deployment.env":  "prod",
				"service.version": "2.3.0",
			},
			SpanAttrs: map[string]string{
				"auth.scheme": "bearer",
				"user.tier":   pick(rng, "free", "pro", "enterprise"),
			},
			NodeID: nodeID,
		})

		// 3. Primary business service
		svcStart := authEnd.Add(time.Duration(2+rng.Intn(5)) * time.Millisecond)
		svcDur := gwEnd.Sub(svcStart) - time.Duration(3*time.Millisecond)
		if svcDur < 10*time.Millisecond {
			svcDur = 10 * time.Millisecond
		}
		svcEnd := svcStart.Add(svcDur)
		svcSpanID := randHex(8)
		svcStatus := "OK"
		svcMsg := ""
		if injectError {
			svcStatus = "ERROR"
			svcMsg = "payment gateway timeout"
		}
		spans = append(spans, model.Span{
			TraceID:           traceID,
			SpanID:            svcSpanID,
			ParentSpanID:      rootSpanID,
			ServiceName:       ep.target,
			Name:              ep.op,
			Kind:              "SERVER",
			StartTimeUnixNano: svcStart.UnixNano(),
			EndTimeUnixNano:   svcEnd.UnixNano(),
			DurationNs:        svcDur.Nanoseconds(),
			StatusCode:        svcStatus,
			StatusMessage:     svcMsg,
			ResourceAttrs: map[string]string{
				"service.name":    ep.target,
				"deployment.env":  "prod",
				"service.version": "3.1.4",
			},
			SpanAttrs: map[string]string{
				"rpc.service": ep.target,
				"region":      pick(rng, "us-east-1", "us-west-2", "eu-central-1"),
			},
			NodeID: nodeID,
		})

		// 4. redis-cache lookup
		cacheStart := svcStart.Add(3 * time.Millisecond)
		cacheDur := time.Duration(2+rng.Intn(8)) * time.Millisecond
		spans = append(spans, model.Span{
			TraceID:           traceID,
			SpanID:            randHex(8),
			ParentSpanID:      svcSpanID,
			ServiceName:       "redis-cache",
			Name:              "GET session_key",
			Kind:              "CLIENT",
			StartTimeUnixNano: cacheStart.UnixNano(),
			EndTimeUnixNano:   cacheStart.Add(cacheDur).UnixNano(),
			DurationNs:        cacheDur.Nanoseconds(),
			StatusCode:        "OK",
			ResourceAttrs: map[string]string{
				"service.name":   "redis-cache",
				"deployment.env": "prod",
			},
			SpanAttrs: map[string]string{
				"db.system": "redis",
				"cache.hit": pick(rng, "true", "false"),
			},
			NodeID: nodeID,
		})

		// 5. postgres-db query
		dbStart := cacheStart.Add(cacheDur + 2*time.Millisecond)
		dbDur := svcDur / 2
		if dbDur < 6*time.Millisecond {
			dbDur = 6 * time.Millisecond
		}
		spans = append(spans, model.Span{
			TraceID:           traceID,
			SpanID:            randHex(8),
			ParentSpanID:      svcSpanID,
			ServiceName:       "postgres-db",
			Name:              "SELECT orders",
			Kind:              "CLIENT",
			StartTimeUnixNano: dbStart.UnixNano(),
			EndTimeUnixNano:   dbStart.Add(dbDur).UnixNano(),
			DurationNs:        dbDur.Nanoseconds(),
			StatusCode:        "OK",
			ResourceAttrs: map[string]string{
				"service.name":   "postgres-db",
				"deployment.env": "prod",
			},
			SpanAttrs: map[string]string{
				"db.system":    "postgresql",
				"db.statement": "SELECT * FROM orders WHERE tenant_id = $1 LIMIT 50",
			},
			NodeID: nodeID,
		})

		// 6. payment-svc for order/checkout paths
		if ep.target == "order-svc" {
			payStart := dbStart.Add(dbDur / 2)
			payDur := svcEnd.Sub(payStart) - 2*time.Millisecond
			if payDur < 10*time.Millisecond {
				payDur = 10 * time.Millisecond
			}
			payStatus := "OK"
			payMsg := ""
			var events []model.SpanEvent
			if injectError {
				payStatus = "ERROR"
				payMsg = "upstream processor returned 504"
				events = []model.SpanEvent{
					{
						TimeUnixNano: payStart.Add(payDur).UnixNano(),
						Name:         "exception",
						Attributes: map[string]string{
							"exception.type":    "TimeoutError",
							"exception.message": "payment processor timed out after retry 2/2",
						},
					},
				}
			}
			spans = append(spans, model.Span{
				TraceID:           traceID,
				SpanID:            randHex(8),
				ParentSpanID:      svcSpanID,
				ServiceName:       "payment-svc",
				Name:              "ChargeCard",
				Kind:              "CLIENT",
				StartTimeUnixNano: payStart.UnixNano(),
				EndTimeUnixNano:   payStart.Add(payDur).UnixNano(),
				DurationNs:        payDur.Nanoseconds(),
				StatusCode:        payStatus,
				StatusMessage:     payMsg,
				ResourceAttrs: map[string]string{
					"service.name":   "payment-svc",
					"deployment.env": "prod",
				},
				SpanAttrs: map[string]string{
					"payment.provider": "stripe",
					"http.status_code": map[bool]string{true: "504", false: "200"}[injectError],
				},
				Events: events,
				NodeID: nodeID,
			})
		}

		if traceSink != nil {
			traceSink(spans)
		}
		totalSpans += len(spans)

		// Matching metrics for this trace
		metricBatch = append(metricBatch,
			model.MetricPoint{
				TimestampUnixNano: tStart.UnixNano(),
				ServiceName:       "api-gateway",
				Name:              "http.server.request.duration",
				Description:       "Duration of inbound HTTP requests",
				Unit:              "ms",
				Type:              "HISTOGRAM",
				Value:             float64(baseDurMs),
				Count:             1,
				Sum:               float64(baseDurMs),
				Attributes: map[string]string{
					"http.method": ep.method,
					"http.route":  ep.path,
					"status_code": gwCode,
				},
				NodeID: nodeID,
			},
			model.MetricPoint{
				TimestampUnixNano: tStart.UnixNano(),
				ServiceName:       ep.target,
				Name:              "http.server.active_requests",
				Description:       "Active in-flight requests",
				Unit:              "1",
				Type:              "GAUGE",
				Value:             float64(4 + rng.Intn(28)),
				Attributes: map[string]string{
					"service": ep.target,
				},
				NodeID: nodeID,
			},
			model.MetricPoint{
				TimestampUnixNano: tStart.UnixNano(),
				ServiceName:       "postgres-db",
				Name:              "db.client.connections",
				Description:       "Active database pool connections",
				Unit:              "1",
				Type:              "GAUGE",
				Value:             float64(6 + rng.Intn(19)),
				Attributes: map[string]string{
					"db.system": "postgresql",
				},
				NodeID: nodeID,
			},
			model.MetricPoint{
				TimestampUnixNano: tStart.UnixNano(),
				ServiceName:       ep.target,
				Name:              "process.cpu.utilization",
				Description:       "Process CPU utilization ratio",
				Unit:              "%",
				Type:              "GAUGE",
				Value:             18.0 + rng.Float64()*58.0,
				Attributes: map[string]string{
					"env": "prod",
				},
				NodeID: nodeID,
			},
		)

		profileBatch = append(profileBatch, buildDemoProfileSamples(rng, tStart.UnixNano(), ep.target, ep.op, traceID, svcSpanID, rootSpanID, nodeID, injectSlow)...)
	}

	if metricSink != nil && len(metricBatch) > 0 {
		metricSink(metricBatch)
		totalMetrics = len(metricBatch)
	}
	if profileSink != nil && len(profileBatch) > 0 {
		profileSink(profileBatch)
		totalProfiles = len(profileBatch)
	}

	return totalSpans, totalMetrics, totalProfiles
}

func buildDemoProfileSamples(
	rng *mrand.Rand,
	tsNs int64,
	targetSvc, op, traceID, svcSpanID, rootSpanID, nodeID string,
	slow bool,
) []model.ProfileSample {
	scale := int64(1)
	if slow {
		scale = 3
	}
	type stackTemplate struct {
		service string
		spanID  string
		stack   string
		cpuNs   int64
		heapB   int64
		samples int64
	}
	templates := []stackTemplate{
		{
			service: "api-gateway",
			spanID:  rootSpanID,
			stack:   "runtime.mcall;net/http.(*conn).serve;api-gateway/router.ServeHTTP;api-gateway/middleware.RateLimit;encoding/json.Marshal",
			cpuNs:   (4_200_000 + int64(rng.Intn(3_500_000))) * scale,
			heapB:   24_576 + int64(rng.Intn(32_768)),
			samples: 3 + int64(rng.Intn(4)),
		},
		{
			service: "auth-svc",
			spanID:  rootSpanID,
			stack:   "runtime.mcall;google.golang.org/grpc.(*Server).handleStream;auth-svc/jwt.VerifyJWT;crypto/rsa.VerifyPKCS1v15;math/big.(*Int).Exp",
			cpuNs:   6_800_000 + int64(rng.Intn(4_000_000)),
			heapB:   16_384 + int64(rng.Intn(16_384)),
			samples: 4 + int64(rng.Intn(4)),
		},
		{
			service: targetSvc,
			spanID:  svcSpanID,
			stack:   fmt.Sprintf("runtime.mcall;net/http.(*conn).serve;%s/handler.%s;%s/repo.QueryOrders;database/sql.(*DB).QueryContext;github.com/lib/pq.(*conn).readMessage", targetSvc, op, targetSvc),
			cpuNs:   (11_500_000 + int64(rng.Intn(8_000_000))) * scale,
			heapB:   131_072 + int64(rng.Intn(196_608)),
			samples: 6 + int64(rng.Intn(6)),
		},
		{
			service: targetSvc,
			spanID:  svcSpanID,
			stack:   fmt.Sprintf("runtime.mcall;net/http.(*conn).serve;%s/handler.%s;%s/codec.EncodeResponse;compress/gzip.(*Writer).Write;compress/flate.(*compressor).deflate", targetSvc, op, targetSvc),
			cpuNs:   (7_400_000 + int64(rng.Intn(5_000_000))) * scale,
			heapB:   262_144 + int64(rng.Intn(262_144)),
			samples: 5 + int64(rng.Intn(5)),
		},
		{
			service: targetSvc,
			spanID:  svcSpanID,
			stack:   fmt.Sprintf("runtime.mcall;net/http.(*conn).serve;%s/handler.%s;redis/client.Get;bufio.(*Reader).ReadSlice;syscall.Read", targetSvc, op),
			cpuNs:   2_900_000 + int64(rng.Intn(2_500_000)),
			heapB:   32_768 + int64(rng.Intn(49_152)),
			samples: 2 + int64(rng.Intn(3)),
		},
	}

	out := make([]model.ProfileSample, 0, len(templates)*2)
	for _, tpl := range templates {
		out = append(out,
			model.ProfileSample{
				TimestampUnixNano: tsNs,
				DurationNs:        10_000_000_000,
				ServiceName:       tpl.service,
				ProfileType:       "cpu",
				Unit:              "nanoseconds",
				Stack:             tpl.stack,
				Value:             tpl.cpuNs,
				Count:             tpl.samples,
				TraceID:           traceID,
				SpanID:            tpl.spanID,
				Labels:            map[string]string{"env": "prod", "op": op},
				NodeID:            nodeID,
			},
			model.ProfileSample{
				TimestampUnixNano: tsNs,
				ServiceName:       tpl.service,
				ProfileType:       "inuse_space",
				Unit:              "bytes",
				Stack:             tpl.stack,
				Value:             tpl.heapB,
				Count:             tpl.samples,
				TraceID:           traceID,
				SpanID:            tpl.spanID,
				Labels:            map[string]string{"env": "prod", "op": op},
				NodeID:            nodeID,
			},
		)
	}
	return out
}

func randHex(numBytes int) string {
	b := make([]byte, numBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func pick(rng *mrand.Rand, vals ...string) string {
	return vals[rng.Intn(len(vals))]
}
