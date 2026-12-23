package cluster

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/stratum-otel/collector/internal/model"
)

func TestForwardingSplitsLargeBatches(t *testing.T) {
	received := map[string]int{}
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		var spans []model.Span
		if err := json.NewDecoder(r.Body).Decode(&spans); err != nil || r.ContentLength > 4096 || requests == 2 {
			http.Error(w, "refused", http.StatusRequestEntityTooLarge)
			return
		}
		for _, sp := range spans {
			received[sp.SpanID]++
		}
	}))
	defer srv.Close()

	router := NewSpanRouter(NewManager("self", "", nil), func(spans []model.Span) {
		for _, sp := range spans {
			received[sp.SpanID]++
		}
	})
	var spans []model.Span
	for i := 0; i < 100; i++ {
		spans = append(spans, model.Span{TraceID: "t", SpanID: strconv.Itoa(i)})
	}
	router.forwardOrKeep(context.Background(), srv.URL, spans, 4096)
	if requests < 3 || len(received) != 100 {
		t.Fatalf("%d requests delivered %d of 100 spans", requests, len(received))
	}
	for id, n := range received {
		if n != 1 {
			t.Fatalf("span %s delivered %d times", id, n)
		}
	}
	if st := router.manager.Status(); st.ForwardErrors != 1 {
		t.Fatalf("the refused request must be counted: %+v", st)
	}
}
