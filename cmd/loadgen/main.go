package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	mrand "math/rand"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/stratum-otel/collector/internal/auth"
)

func main() {
	mode := flag.String("mode", "grpc", "export mode: grpc or http")
	grpcAddr := flag.String("otlp-grpc", "127.0.0.1:4317", "OTLP gRPC endpoint")
	httpURL := flag.String("otlp-http", "http://127.0.0.1:4318", "OTLP HTTP base URL")
	rate := flag.Int("rate", 5, "traces per second")
	duration := flag.Duration("duration", 10*time.Second, "how long to generate traffic")
	tlsCA := flag.String("tls-ca", "", "connect with TLS, trusting this CA file (or \"system\")")
	flag.Parse()
	token := strings.TrimSpace(os.Getenv("STRATUM_AUTH_TOKEN"))

	var tlsCfg *tls.Config
	if *tlsCA != "" {
		caFile := *tlsCA
		if caFile == "system" {
			caFile = ""
		}
		var err error
		if tlsCfg, err = auth.ClientTLS(caFile); err != nil {
			log.Fatal(err)
		}
	}

	if *rate <= 0 {
		*rate = 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()

	var (
		traceClient   collectortracepb.TraceServiceClient
		metricsClient collectormetricspb.MetricsServiceClient
		conn          *grpc.ClientConn
		httpClient    = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}
	)

	if *mode == "grpc" {
		creds := insecure.NewCredentials()
		if tlsCfg != nil {
			creds = credentials.NewTLS(tlsCfg)
		}
		if token != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		}
		var err error
		conn, err = grpc.NewClient(*grpcAddr, grpc.WithTransportCredentials(creds))
		if err != nil {
			log.Fatalf("connect otlp grpc: %v", err)
		}
		defer conn.Close()
		traceClient = collectortracepb.NewTraceServiceClient(conn)
		metricsClient = collectormetricspb.NewMetricsServiceClient(conn)
	}

	interval := time.Second / time.Duration(*rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	rng := mrand.New(mrand.NewSource(time.Now().UnixNano()))
	sent := 0
	log.Printf("loadgen started: mode=%s rate=%d/s duration=%s", *mode, *rate, *duration)

	for {
		select {
		case <-ctx.Done():
			log.Printf("loadgen finished: sent %d traces", sent)
			return
		case <-ticker.C:
			tReq, mReq := buildSyntheticBatch(rng)
			var err error
			if *mode == "grpc" {
				_, err = traceClient.Export(ctx, tReq)
				if err == nil {
					_, err = metricsClient.Export(ctx, mReq)
				}
			} else {
				err = postProto(ctx, httpClient, token, *httpURL+"/v1/traces", tReq)
				if err == nil {
					err = postProto(ctx, httpClient, token, *httpURL+"/v1/metrics", mReq)
				}
			}
			if err != nil {
				log.Printf("export error: %v", err)
				continue
			}
			sent++
		}
	}
}

func postProto(ctx context.Context, client *http.Client, token, url string, msg proto.Message) error {
	data, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}

func buildSyntheticBatch(rng *mrand.Rand) (*collectortracepb.ExportTraceServiceRequest, *collectormetricspb.ExportMetricsServiceRequest) {
	traceID := randBytes(16)
	rootID := randBytes(8)
	childID := randBytes(8)
	now := time.Now()
	isErr := rng.Float64() < 0.15
	durMs := int64(30 + rng.Intn(160))
	if rng.Float64() < 0.15 {
		durMs = int64(550 + rng.Intn(500))
	}
	end := now.Add(time.Duration(durMs) * time.Millisecond)

	status := &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK}
	if isErr {
		status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "injected loadgen error"}
	}

	tReq := &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{
			{
				Resource: resourceWithService("api-gateway"),
				ScopeSpans: []*tracepb.ScopeSpans{{
					Spans: []*tracepb.Span{{
						TraceId:           traceID,
						SpanId:            rootID,
						Name:              "POST /api/v1/orders",
						Kind:              tracepb.Span_SPAN_KIND_SERVER,
						StartTimeUnixNano: uint64(now.UnixNano()),
						EndTimeUnixNano:   uint64(end.UnixNano()),
						Status:            status,
						Attributes: []*commonpb.KeyValue{
							kvStr("http.method", "POST"),
							kvStr("trace.hex", hex.EncodeToString(traceID)),
						},
					}},
				}},
			},
			{
				Resource: resourceWithService("order-svc"),
				ScopeSpans: []*tracepb.ScopeSpans{{
					Spans: []*tracepb.Span{{
						TraceId:           traceID,
						SpanId:            childID,
						ParentSpanId:      rootID,
						Name:              "CreateOrder",
						Kind:              tracepb.Span_SPAN_KIND_SERVER,
						StartTimeUnixNano: uint64(now.Add(5 * time.Millisecond).UnixNano()),
						EndTimeUnixNano:   uint64(end.Add(-5 * time.Millisecond).UnixNano()),
						Status:            status,
					}},
				}},
			},
		},
	}

	mReq := &collectormetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{
			Resource: resourceWithService("api-gateway"),
			ScopeMetrics: []*metricspb.ScopeMetrics{{
				Metrics: []*metricspb.Metric{{
					Name: "http.server.request.duration",
					Unit: "ms",
					Data: &metricspb.Metric_Gauge{
						Gauge: &metricspb.Gauge{
							DataPoints: []*metricspb.NumberDataPoint{{
								TimeUnixNano: uint64(now.UnixNano()),
								Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: float64(durMs)},
							}},
						},
					},
				}},
			}},
		}},
	}
	return tReq, mReq
}

func resourceWithService(name string) *resourcepb.Resource {
	return &resourcepb.Resource{
		Attributes: []*commonpb.KeyValue{kvStr("service.name", name)},
	}
}

func kvStr(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   k,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}},
	}
}

func randBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}
