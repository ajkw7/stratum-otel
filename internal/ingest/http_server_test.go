package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/stratum-otel/collector/internal/model"
)

func TestOTLPHTTPProtobufAndJSONGzip(t *testing.T) {
	var got []model.Span
	srv := NewHTTPServer("node-test", func(ctx context.Context, spans []model.Span) {
		got = append(got, spans...)
	}, nil)
	handler := srv.Handler()

	reqMsg := &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{
					{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "svc-a"}}},
				},
			},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           []byte{1, 2, 3, 4, 5, 6, 7, 8},
					SpanId:            []byte{9, 10, 11, 12},
					Name:              "op-1",
					StartTimeUnixNano: 100,
					EndTimeUnixNano:   500,
				}},
			}},
		}},
	}

	// 1. Protobuf
	pbBytes, err := proto.Marshal(reqMsg)
	if err != nil {
		t.Fatal(err)
	}
	w1 := httptest.NewRecorder()
	r1 := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(pbBytes))
	r1.Header.Set("Content-Type", "application/x-protobuf")
	handler.ServeHTTP(w1, r1)
	if w1.Code != http.StatusOK {
		t.Fatalf("protobuf status = %d: %s", w1.Code, w1.Body.String())
	}

	// 2. Gzipped JSON
	jsonBytes, err := protojson.Marshal(reqMsg)
	if err != nil {
		t.Fatal(err)
	}
	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	_, _ = gz.Write(jsonBytes)
	_ = gz.Close()

	w2 := httptest.NewRecorder()
	r2 := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(gzBuf.Bytes()))
	r2.Header.Set("Content-Type", "application/json")
	r2.Header.Set("Content-Encoding", "gzip")
	handler.ServeHTTP(w2, r2)
	if w2.Code != http.StatusOK {
		t.Fatalf("json+gzip status = %d: %s", w2.Code, w2.Body.String())
	}

	if len(got) != 2 {
		t.Fatalf("expected 2 spans ingested, got %d", len(got))
	}
}
