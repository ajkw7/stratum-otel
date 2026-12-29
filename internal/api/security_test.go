package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stratum-otel/collector/internal/auth"
	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/ingest"
	"github.com/stratum-otel/collector/internal/model"
	"github.com/stratum-otel/collector/internal/query"
	"github.com/stratum-otel/collector/internal/sampler"
	"github.com/stratum-otel/collector/internal/storage"
)

func newTestServer(t *testing.T, id string, peers ...config.PeerConfig) *Server {
	t.Helper()
	store, err := storage.NewStore(t.TempDir(), config.StorageConfig{FlushInterval: time.Hour, MaxBatchRows: 1000})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	samp := sampler.NewEngine(config.SamplerConfig{DecisionWait: time.Hour, ProbabilisticRate: 1}, store.AppendSpans)
	cm := cluster.NewManager(id, "", peers)
	router := cluster.NewSpanRouter(cm, samp.Ingest)
	s := NewServer(id, store, samp, cm, router, query.NewFederatedEngine(query.NewEngine(store, id), cm))
	s.AllowHosts("example.com") // httptest's Host
	return s
}

func newManager(id, token string, peers []config.PeerConfig) *cluster.Manager {
	m := cluster.NewManager(id, "", peers)
	m.SecurePeers(token, nil)
	return m
}

func do(t *testing.T, h http.Handler, method, path, body string, headers ...string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestTokenIsRequiredWhenSet(t *testing.T) {
	s := newTestServer(t, "n1")
	if code := do(t, s.Handler(), "GET", "/api/v1/services", "").Code; code != http.StatusOK {
		t.Fatalf("without a token configured: got %d", code)
	}
	if err := s.Secure("s3cret", nil, nil); err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	for _, path := range []string{"/", "/api/v1/services", "/api/v1/export/traces.arrow", "/internal/v1/forward/traces"} {
		rec := do(t, h, "GET", path, "")
		if rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") == "" {
			t.Errorf("%s without a token: got %d", path, rec.Code)
		}
		if code := do(t, h, "GET", path, "", "Authorization", "Bearer wrong").Code; code != http.StatusUnauthorized {
			t.Errorf("%s with a wrong token: got %d", path, code)
		}
	}
	if code := do(t, h, "GET", "/api/v1/services", "", "Authorization", "Bearer s3cret").Code; code != http.StatusOK {
		t.Errorf("bearer token: got %d", code)
	}
	if code := do(t, h, "GET", "/", "", "Authorization", "Basic dXNlcjpzM2NyZXQ=").Code; code != http.StatusOK { // user:s3cret
		t.Errorf("token as basic-auth password: got %d", code)
	}
	if code := do(t, h, "GET", "/internal/v1/health", "").Code; code != http.StatusOK {
		t.Errorf("health probe: got %d", code)
	}
}

func TestOtherOriginsAreRefusedUnlessListed(t *testing.T) {
	s := newTestServer(t, "n1")
	if err := s.Secure("", nil, []string{"https://grafana.example"}); err != nil {
		t.Fatal(err)
	}
	h := s.Handler()

	rec := do(t, h, "GET", "/api/v1/services", "", "Origin", "https://evil.example")
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Errorf("unlisted origin may read responses: %q", got)
	}
	if code := do(t, h, "POST", "/api/v1/storage/flush", "", "Origin", "https://evil.example").Code; code != http.StatusForbidden {
		t.Errorf("unlisted origin may change state: got %d", code)
	}
	if code := do(t, h, "POST", "/api/v1/storage/flush", "", "Origin", "http://example.com").Code; code != http.StatusOK { // httptest's Host
		t.Errorf("the UI's own origin: got %d", code)
	}
	rec = do(t, h, "POST", "/api/v1/storage/flush", "", "Origin", "https://grafana.example")
	if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Origin") != "https://grafana.example" {
		t.Errorf("listed origin: got %d %v", rec.Code, rec.Header())
	}
	if code := do(t, h, "OPTIONS", "/api/v1/sampler/policies", "", "Origin", "https://grafana.example").Code; code != http.StatusNoContent {
		t.Errorf("preflight from a listed origin: got %d", code)
	}
}

func TestUnknownHostsAreRefusedWithoutAToken(t *testing.T) {
	s := newTestServer(t, "n1")
	s.clusterMgr = cluster.NewManager("n1", "http://collector-1:8080", nil)
	s = NewServer("n1", s.store, s.sampler, s.clusterMgr, s.router, s.fedQuery)
	s.AllowHosts("Otel.internal", "with-port:8080")

	get := func(h http.Handler, host, path string) int {
		req := httptest.NewRequest("GET", path, nil)
		req.Host = host
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	h := s.Handler()
	for _, host := range []string{"localhost", "LOCALHOST:8080", "localhost.:8080", "127.0.0.1:8080", "[::1]:8080", "[::1]",
		"192.168.1.5:8080", "collector-1:8080", "otel.internal", "with-port"} {
		if code := get(h, host, "/api/v1/services"); code != http.StatusOK {
			t.Errorf("%s: got %d", host, code)
		}
	}
	for _, host := range []string{"evil.example:8080", "localhost.evil.example", "127.0.0.1.evil.example", ""} {
		for _, path := range []string{"/", "/api/v1/services", "/internal/v1/forward/traces"} {
			if code := get(h, host, path); code != http.StatusForbidden {
				t.Errorf("%q %s: got %d", host, path, code)
			}
		}
		if code := get(h, host, "/internal/v1/health"); code != http.StatusOK {
			t.Errorf("%q health probe: got %d", host, code)
		}
	}

	if err := s.Secure("s3cret", nil, nil); err != nil {
		t.Fatal(err)
	}
	if code := get(s.Handler(), "any.example", "/"); code != http.StatusUnauthorized {
		t.Errorf("with a token the host must not matter: got %d", code)
	}
}

func TestForwardedSpansAreRefusedWhenMemoryIsFull(t *testing.T) {
	s := newTestServer(t, "n1")
	buffered := int64(100)
	s.LimitMemory(ingest.NewMemoryLimiter(100, func() int64 { return buffered }))
	const body = `[{"trace_id": "t1", "span_id": "s1"}]`
	if code := do(t, s.Handler(), "POST", "/internal/v1/forward/traces", body).Code; code != http.StatusServiceUnavailable {
		t.Errorf("full: got %d", code)
	}
	buffered = 0
	if code := do(t, s.Handler(), "POST", "/internal/v1/forward/traces", body).Code; code != http.StatusOK {
		t.Errorf("empty: got %d", code)
	}
	if n := s.sampler.Stats().SpansReceived; n != 1 {
		t.Errorf("the sampler got %d spans", n)
	}
}

func TestPolicyChangesAreSaved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "policies.json")
	s := newTestServer(t, "n1")
	s.SavePoliciesTo(path)
	put := func(body string) int {
		return do(t, s.Handler(), "PUT", "/api/v1/sampler/policies", body).Code
	}
	if code := put(`{"probabilistic_rate": 0.25, "attribute_rules": [{"service": "a", "key": "k", "value": "v"}]}`); code != http.StatusOK {
		t.Fatalf("first change: got %d", code)
	}
	if code := put(`{"Latency_Threshold_Ms": 0, "error_policy": null, "attribute_rules": [{"service": "b"}]}`); code != http.StatusOK {
		t.Fatalf("second change: got %d", code)
	}
	for _, bad := range []string{`{"probabilistic_rate": "x"}`, `[]`, ``} {
		if code := put(bad); code != http.StatusBadRequest {
			t.Errorf("%q: got %d", bad, code)
		}
	}

	saved, err := sampler.LoadSavedPolicies(path)
	if err != nil {
		t.Fatal(err)
	}
	base := config.SamplerConfig{DecisionWait: time.Minute, ErrorPolicy: true, LatencyThresholdMs: 500, ProbabilisticRate: 1}
	got, err := saved.Apply(base)
	if err != nil {
		t.Fatal(err)
	}
	want := base // settings that were never changed follow the configuration
	want.LatencyThresholdMs, want.ProbabilisticRate = 0, 0.25
	want.AttributeRules = []config.AttributeRule{{Service: "b"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("after a restart: got %+v, want %+v", got, want)
	}
	if live := s.sampler.Stats().Config; live.ProbabilisticRate != 0.25 || !reflect.DeepEqual(live.AttributeRules, want.AttributeRules) {
		t.Errorf("in use: %+v", live)
	}

	s.SavePoliciesTo(filepath.Join(path, "not-a-directory"))
	if code := put(`{"probabilistic_rate": 0.75}`); code != http.StatusInternalServerError {
		t.Errorf("a change that cannot be saved: got %d", code)
	}
	if rate := s.sampler.Stats().Config.ProbabilisticRate; rate != 0.25 {
		t.Errorf("a change that was refused is in use: %v", rate)
	}
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = ' '
	}
	return len(p), nil
}

func TestForwardRouteLimitsTheBody(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/internal/v1/forward/traces", http.NoBody)
	req.Body = http.MaxBytesReader(nil, readCloser{zeros{}}, cluster.MaxForwardBytes+1<<20)
	newTestServer(t, "n1").Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
}

type readCloser struct{ zeros }

func (readCloser) Close() error { return nil }

func writeCert(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	for file, block := range map[string]*pem.Block{
		certFile: {Type: "CERTIFICATE", Bytes: der}, keyFile: {Type: "PRIVATE KEY", Bytes: keyDER},
	} {
		if err := os.WriteFile(file, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return certFile, keyFile
}

func TestPeersTalkOverTLSWithTheToken(t *testing.T) {
	certFile, keyFile := writeCert(t)
	serverTLS, err := auth.ServerTLS(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	receiver := newTestServer(t, "n2")
	if err := receiver.Secure("s3cret", serverTLS, nil); err != nil {
		t.Fatal(err)
	}
	if err := receiver.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = receiver.Stop(context.Background()) }()

	send := func(token string) cluster.ClusterStatus {
		sender := newTestServer(t, "n1", config.PeerConfig{ID: "n2", HTTPAddr: "https://" + receiver.Addr()})
		peerTLS, err := auth.ClientTLS(certFile)
		if err != nil {
			t.Fatal(err)
		}
		sender.clusterMgr.SecurePeers(token, peerTLS)
		var spans []model.Span
		for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p"} {
			spans = append(spans, model.Span{TraceID: strings.Repeat(id, 32), SpanID: id})
		}
		sender.router.Route(context.Background(), spans)
		return sender.clusterMgr.Status()
	}
	if st := send("s3cret"); st.ForwardedSpans == 0 || st.ForwardErrors != 0 {
		t.Fatalf("with the token: %+v", st)
	}
	if st := send("wrong"); st.ForwardedSpans != 0 || st.ForwardErrors == 0 || st.LocalSpans != 16 {
		t.Fatalf("with a wrong token spans must stay local: %+v", st)
	}
}

func TestMetricQueriesWithNaNAreAnswered(t *testing.T) {
	s := newTestServer(t, "n1")
	now := time.Now().UnixNano()
	s.store.AppendMetrics([]model.MetricPoint{
		{TimestampUnixNano: now, ServiceName: "a", Name: "m", Value: math.NaN()},
		{TimestampUnixNano: now, ServiceName: "a", Name: "m", Value: 2},
	})
	rec := do(t, s.Handler(), "GET", "/api/v1/metrics/query?name=m&agg=avg&step=60", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"value":2}`) {
		t.Errorf("got %d %q", rec.Code, rec.Body)
	}
}

func TestResponsesThatCannotBeEncodedAreErrors(t *testing.T) {
	rec := httptest.NewRecorder()
	writeJSON(rec, http.StatusOK, math.NaN())
	if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "error") {
		t.Errorf("got %d %q", rec.Code, rec.Body)
	}
}
