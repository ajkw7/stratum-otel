package ingest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/stratum-otel/collector/internal/model"
)

func TestOTLPHTTPLogs(t *testing.T) {
	var got []model.LogRecord
	srv := NewHTTPServer("n", nil, nil)
	post := func(body string) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec.Code
	}
	if code := post(`{}`); code != http.StatusNotFound {
		t.Errorf("before AcceptLogs: got %d", code)
	}
	srv.AcceptLogs(func(_ context.Context, records []model.LogRecord) { got = append(got, records...) })
	body := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"1544712660000000001","severityNumber":17,
		"traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174","body":{"stringValue":"boom"}}]}]}]}`
	if code := post(body); code != http.StatusOK {
		t.Fatalf("got %d", code)
	}
	if len(got) != 1 || got[0].Body != "boom" || got[0].TraceID != "5b8efff798038103d269b633813fc60c" ||
		got[0].TimestampUnixNano != 1544712660000000001 || got[0].SeverityNumber != 17 {
		t.Errorf("got %+v", got)
	}
	if code := post(`{"resourceLogs": 1}`); code != http.StatusBadRequest {
		t.Errorf("invalid body: got %d", code)
	}
	srv.LimitMemory(NewMemoryLimiter(1, func() int64 { return 1 }))
	if code := post(body); code != http.StatusServiceUnavailable || len(got) != 1 {
		t.Errorf("full memory: got %d, %d records", code, len(got))
	}
}

func TestOTLPGRPCLogs(t *testing.T) {
	got := make(chan []model.LogRecord, 1)
	srv := NewGRPCServer("n", nil, nil)
	srv.Secure("s3cret", nil)
	srv.AcceptLogs(func(_ context.Context, records []model.LogRecord) { got <- records })
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := collectorlogspb.NewLogsServiceClient(conn)
	req := &collectorlogspb.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{EventName: "e"}}}},
	}}}
	if _, err := client.Export(context.Background(), req); status.Code(err) != codes.Unauthenticated {
		t.Errorf("without the token: %v", err)
	}
	if _, err := client.Export(metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer s3cret"), req); err != nil {
		t.Fatal(err)
	}
	if records := <-got; len(records) != 1 || records[0].EventName != "e" {
		t.Errorf("got %+v", records)
	}
}
