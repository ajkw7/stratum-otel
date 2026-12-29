package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"

	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/storage"
)

func TestHTTPProfilesEndpointsGzipMagicFoldedAuthAndLimits(t *testing.T) {
	var got []model.ProfileSample
	srv := NewHTTPServer("node-1", nil, nil)

	// Before AcceptProfiles, /v1/profiles and /ingest/pprof return 404.
	for _, path := range []string{"/v1/profiles", "/ingest/pprof"} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("a;b 1\n"))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s before AcceptProfiles: got %d, want 404", path, rec.Code)
		}
	}

	srv.AcceptProfiles(func(_ context.Context, samples []model.ProfileSample) {
		got = append(got, samples...)
	})

	// 1. Real Go runtime/pprof goroutine profile (gzipped) WITHOUT Content-Encoding header -> magic bytes auto-detected.
	var gzProfile bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&gzProfile, 0); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/profiles?service=checkout-svc&trace_id=tr123", bytes.NewReader(gzProfile.Bytes()))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/v1/profiles gzip magic: got %d %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		AcceptedSamples int      `json:"accepted_samples"`
		ProfileTypes    []string `json:"profile_types"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.AcceptedSamples == 0 || len(resp.ProfileTypes) == 0 || resp.ProfileTypes[0] != "goroutine" {
		t.Fatalf("unexpected upload response: %+v", resp)
	}
	if got[0].ServiceName != "checkout-svc" || got[0].TraceID != "tr123" {
		t.Errorf("query params not applied: %+v", got[0])
	}

	// 2. Folded text/plain stack on /ingest/pprof.
	prevLen := len(got)
	req = httptest.NewRequest(http.MethodPost, "/ingest/pprof?service=worker&profile_type=cpu&unit=nanoseconds", strings.NewReader("root;work 500\n"))
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || len(got) != prevLen+1 {
		t.Fatalf("folded stack: code=%d len=%d prev=%d", rec.Code, len(got), prevLen)
	}

	// 3. Invalid payload -> 400.
	req = httptest.NewRequest(http.MethodPost, "/v1/profiles", strings.NewReader("not-valid-pprof-\xff\xff\xff"))
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("invalid pprof: got %d, want 400", rec.Code)
	}

	// 4. Gzip bomb (> 32 MiB decompressed) -> 413 Request Entity Too Large.
	var bomb bytes.Buffer
	gz := gzip.NewWriter(&bomb)
	chunk := make([]byte, 1<<20)
	for i := 0; i < 34; i++ {
		_, _ = gz.Write(chunk)
	}
	_ = gz.Close()
	req = httptest.NewRequest(http.MethodPost, "/v1/profiles", bytes.NewReader(bomb.Bytes()))
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("gzip bomb: got %d, want 413", rec.Code)
	}

	// 5. Auth token enforcement.
	srv.Secure("tok-secret", nil)
	req = httptest.NewRequest(http.MethodPost, "/v1/profiles", strings.NewReader("a;b 1\n"))
	req.Header.Set("Content-Type", "text/plain")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("missing token: got %d, want 401", rec.Code)
	}

	// 6. MemoryLimiter enforcement -> 503.
	srv.LimitMemory(NewMemoryLimiter(1, func() int64 { return 1 }))
	req = httptest.NewRequest(http.MethodPost, "/v1/profiles", strings.NewReader("a;b 1\n"))
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("Authorization", "Bearer tok-secret")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("memory full: got %d, want 503", rec.Code)
	}
}

func TestWALProfileCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	n := startNode(t, dir, WALOptions{SyncInterval: 0}, keepAll)

	// Log 2 profile batches: flush first, leave second only in WAL.
	first := []model.ProfileSample{{
		TimestampUnixNano: 1000,
		ServiceName:       "svc-a",
		ProfileType:       "cpu",
		Unit:              "nanoseconds",
		Stack:             "root;flushed",
		Value:             100,
		Count:             1,
	}}
	n.wal.LogProfiles(first)
	n.store.AppendProfiles(first)
	if _, err := n.store.Flush(); err != nil {
		t.Fatal(err)
	}

	second := []model.ProfileSample{{
		TimestampUnixNano: 2000,
		ServiceName:       "svc-a",
		ProfileType:       "cpu",
		Unit:              "nanoseconds",
		Stack:             "root;unflushed",
		Value:             250,
		Count:             2,
	}}
	n.wal.LogProfiles(second)
	n.store.AppendProfiles(second)

	// Simulate abrupt crash before second batch is flushed.
	crashedDir := n.crash(t)
	recovered := startNode(t, crashedDir, WALOptions{SyncInterval: 0}, keepAll)

	got, err := recovered.store.QueryProfiles(storage.ProfileFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 profile samples after crash recovery (no loss, no duplication), got %d: %+v", len(got), got)
	}
	var total int64
	for _, s := range got {
		total += s.Value
	}
	if total != 350 {
		t.Errorf("total recovered value = %d, want 350", total)
	}
}

// What a profile expands to is reserved while it is decoded, not only afterwards.
func TestProfileExpansionIsRefusedWhileDecoding(t *testing.T) {
	prof := &model.PprofProfile{
		StringTable: []string{"", "cpu", "nanoseconds", "n", strings.Repeat("x", 1000)},
		SampleTypes: []model.PprofValueType{{Type: 1, Unit: 2}},
		Functions:   []model.PprofFunction{{ID: 1, Name: 4}},
	}
	// Every sample has a stack of its own of 60 kB.
	const samples = 900
	for i := range samples {
		loc := model.PprofLocation{ID: uint64(i + 1), Address: uint64(i)}
		lines := []model.PprofLine{{FunctionID: uint64(1000 + i)}}
		for range 60 {
			lines = append(lines, model.PprofLine{FunctionID: 1})
		}
		loc.Lines = lines
		prof.Locations = append(prof.Locations, loc)
		prof.Samples = append(prof.Samples, model.PprofSample{LocationIDs: []uint64{loc.ID}, Values: []int64{1}})
	}
	raw, err := model.EncodePprof(prof, true)
	if err != nil {
		t.Fatal(err)
	}
	var gzBody bytes.Buffer
	gz := gzip.NewWriter(&gzBody)
	_, _ = gz.Write(bytes.Repeat([]byte("# comment\n"), 3<<20))
	_ = gz.Close()

	memory := NewMemoryLimiter(4<<20, func() int64 { return 1 })
	srv := NewHTTPServer("node-1", nil, nil)
	srv.LimitMemory(memory)
	srv.AcceptProfiles(func(context.Context, []model.ProfileSample) { t.Error("the profile was accepted") })
	post := func(path, contentType string, body []byte) (rec *httptest.ResponseRecorder, allocated uint64) {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		req.Header.Set("Content-Type", contentType)
		rec = httptest.NewRecorder()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		srv.Handler().ServeHTTP(rec, req)
		runtime.ReadMemStats(&after)
		return rec, after.TotalAlloc - before.TotalAlloc
	}
	for _, path := range []string{"/v1/profiles", "/ingest/pprof"} {
		for what, body := range map[string][]byte{"rows": raw, "decompression": gzBody.Bytes()} {
			rec, n := post(path, "application/octet-stream", body)
			if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
				t.Errorf("%s, %s: got %d %s", path, what, rec.Code, rec.Body)
			}
			if n > 32<<20 {
				t.Errorf("%s, %s: allocated %d bytes with 4 MiB free", path, what, n)
			}
		}
		if rec, _ := post(path, "text/plain", bytes.Repeat([]byte("\n"), 300000)); rec.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("%s with too many lines: got %d, want 413", path, rec.Code)
		}
	}
	if memory.inFlight != 0 {
		t.Errorf("%d bytes are still reserved", memory.inFlight)
	}
}

// A profile larger than a file of the log is one record, which has to be readable again.
func TestLargeProfileIsRecoveredFromWAL(t *testing.T) {
	n := startNode(t, t.TempDir(), WALOptions{SyncInterval: -1, MaxBytes: 32 << 20}, keepAll)
	samples := make([]model.ProfileSample, 200)
	for i := range samples {
		samples[i] = model.ProfileSample{
			TimestampUnixNano: 1000, ServiceName: "svc", ProfileType: "cpu", Unit: "nanoseconds",
			Stack: strings.Repeat("frame;", 10000) + strconv.Itoa(i), Value: 1, Count: 1,
		}
	}
	if size := model.ApproxBytes(samples); size < 2*n.wal.fileLimit() {
		t.Fatalf("%d bytes are not more than the %d of a file", size, n.wal.fileLimit())
	}
	n.wal.LogProfiles(samples)
	n.store.AppendProfiles(samples)
	if unlogged := n.wal.Stats().RowsUnlogged; unlogged != 0 {
		t.Fatalf("%d rows were not logged", unlogged)
	}
	recovered := startNode(t, n.crash(t), WALOptions{SyncInterval: -1}, keepAll)
	got, err := recovered.store.QueryProfiles(storage.ProfileFilter{})
	if err != nil || len(got) != len(samples) || got[199].Stack != samples[199].Stack {
		t.Errorf("recovered %d of %d samples, %v", len(got), len(samples), err)
	}
}
