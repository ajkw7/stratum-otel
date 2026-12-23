package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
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

func TestOversizedBodiesAreRefusedWith413(t *testing.T) {
	handler := NewHTTPServer("node-test", nil, nil).Handler()
	gzipped := func(size int) string {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		_, _ = gz.Write(bytes.Repeat([]byte(" "), size))
		_ = gz.Close()
		return buf.String()
	}
	// Spaces decode as neither JSON nor protobuf, so a body that is read whole gives 400.
	for _, tc := range []struct {
		name, encoding, body string
		want                 int
	}{
		{"at the limit", "", strings.Repeat(" ", maxOTLPBodyBytes), http.StatusBadRequest},
		{"over the limit", "", strings.Repeat(" ", maxOTLPBodyBytes+1), http.StatusRequestEntityTooLarge},
		{"at the limit decompressed", "gzip", gzipped(maxOTLPBodyBytes), http.StatusBadRequest},
		{"over the limit decompressed", "gzip", gzipped(maxOTLPBodyBytes + 1), http.StatusRequestEntityTooLarge},
	} {
		for _, path := range []string{"/v1/traces", "/v1/metrics"} {
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", tc.encoding)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("%s: %s: got %d, want %d", tc.name, path, rec.Code, tc.want)
			}
		}
	}
}

func TestOTLPJSONKeepsHexIDsAndLargeNumbers(t *testing.T) {
	body := `{"resourceSpans":[{"scopeSpans":[{"spans":[{
		"traceId":"5b8efff798038103d269b633813fc60c","spanId":"EEE19B7EC3C1B174","parentSpanId":"eee19b7ec3c1b173",
		"name":"op","startTimeUnixNano":1544712660000000001,"endTimeUnixNano":"1544712661000000003",
		"attributes":[{"key":"n","value":{"intValue":9007199254740993}}],
		"links":[{"traceId":"5b8efff798038103d269b633813fc60d","spanId":"eee19b7ec3c1b175"}]}]}]}]}`
	var msg collectortracepb.ExportTraceServiceRequest
	if err := unmarshalOTLP([]byte(body), true, &msg); err != nil {
		t.Fatal(err)
	}
	span := msg.ResourceSpans[0].ScopeSpans[0].Spans[0]
	for _, id := range []struct {
		got  []byte
		want string
	}{
		{span.TraceId, "5b8efff798038103d269b633813fc60c"},
		{span.SpanId, "eee19b7ec3c1b174"},
		{span.ParentSpanId, "eee19b7ec3c1b173"},
		{span.Links[0].TraceId, "5b8efff798038103d269b633813fc60d"},
		{span.Links[0].SpanId, "eee19b7ec3c1b175"},
	} {
		if got := hex.EncodeToString(id.got); got != id.want {
			t.Errorf("ID = %s, want %s", got, id.want)
		}
	}
	if span.StartTimeUnixNano != 1544712660000000001 || span.EndTimeUnixNano != 1544712661000000003 {
		t.Errorf("times = %d, %d", span.StartTimeUnixNano, span.EndTimeUnixNano)
	}
	if got := span.Attributes[0].Value.GetIntValue(); got != 9007199254740993 {
		t.Errorf("intValue = %d", got)
	}
}
