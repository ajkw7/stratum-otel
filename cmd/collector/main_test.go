package main

import (
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/stratum-otel/collector/internal/config"
	"github.com/stratum-otel/collector/internal/sampler"
)

func TestFlagsOverrideConfigFileOnlyWhenSet(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	raw := `{
		"node_id": "from-file",
		"http_addr": "127.0.0.1:9090",
		"data_dir": "/var/lib/stratum",
		"peers": [{"id": "peer", "http_addr": "http://peer:8080"}],
		"sampler": {"decision_wait": 7000000000, "probabilistic_rate": 0.5},
		"storage": {"compression": "gzip"}
	}`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	fs := flag.NewFlagSet("collector", flag.ContinueOnError)
	cfg, err := loadConfig(fs, []string{"--config", path, "--node-id=from-flag", "--probabilistic-rate=0",
		"--allowed-hosts=a.example, b.example", "--memory-limit-mib=1", "--peer-failure-threshold=5"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != "from-flag" || cfg.Sampler.ProbabilisticRate != 0 {
		t.Fatalf("flags that were set must win: %+v", cfg)
	}
	if len(cfg.AllowedHosts) != 2 || cfg.PeerFailureThreshold != 5 || cfg.MemoryLimitMiB != 64 { // 1 is below the minimum
		t.Fatalf("flags that were set must win: %+v", cfg)
	}
	if cfg.HTTPAddr != "127.0.0.1:9090" || cfg.DataDir != "/var/lib/stratum" || len(cfg.Peers) != 1 ||
		cfg.Sampler.DecisionWait != 7*time.Second || cfg.Storage.Compression != "gzip" {
		t.Fatalf("flags that were not set must leave the file's values: %+v", cfg)
	}
	if cfg.Storage.MaxBatchRows != 4096 || cfg.Sampler.LatencyThresholdMs != 500 {
		t.Fatalf("values in neither place must keep their defaults: %+v", cfg)
	}
}

func TestRetentionMustBePlausible(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	for retention, want := range map[string]time.Duration{`"168h"`: 168 * time.Hour, `0`: 0, `604800`: -1, `"-1h"`: -1, `"5s"`: -1} {
		if err := os.WriteFile(path, []byte(`{"storage": {"retention": `+retention+`}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := loadConfig(flag.NewFlagSet("collector", flag.ContinueOnError), []string{"--config", path})
		if (err != nil) != (want < 0) || (err == nil && (cfg.Storage.Retention != want || !cfg.Storage.Compaction)) {
			t.Errorf("%s: got %+v, %v", retention, cfg.Storage, err)
		}
	}
	cfg, err := loadConfig(flag.NewFlagSet("collector", flag.ContinueOnError), []string{"--retention=24h", "--compaction=false"})
	if err != nil || cfg.Storage.Retention != 24*time.Hour || cfg.Storage.Compaction {
		t.Errorf("flags: got %+v, %v", cfg.Storage, err)
	}
}

func TestSavedPoliciesOverrideTheConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sampling_policies.json")
	cfg := config.DefaultConfig()
	want := cfg.Sampler
	if err := applySavedPolicies(&cfg, path); err != nil || !reflect.DeepEqual(cfg.Sampler, want) {
		t.Fatalf("without a file: %v, %+v", err, cfg.Sampler)
	}

	change, err := sampler.ParsePolicyChange([]byte(`{"probabilistic_rate": 7, "decision_wait": "4s"}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := (sampler.SharedPolicies{}).Change(change, "n").Save(path); err != nil {
		t.Fatal(err)
	}
	want.ProbabilisticRate, want.DecisionWait = 1, 4*time.Second // 7 is out of range
	if err := applySavedPolicies(&cfg, path); err != nil || !reflect.DeepEqual(cfg.Sampler, want) {
		t.Fatalf("got %v, %+v", err, cfg.Sampler)
	}

	if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if applySavedPolicies(&cfg, path) == nil {
		t.Error("a damaged file must be reported")
	}
}

func TestListeningBeyondLoopbackNeedsAToken(t *testing.T) {
	t.Setenv("STRATUM_AUTH_TOKEN", "")
	load := func(args ...string) error {
		_, err := loadConfig(flag.NewFlagSet("collector", flag.ContinueOnError), args)
		return err
	}
	if err := load(); err != nil {
		t.Fatalf("defaults must work without setup: %v", err)
	}
	for _, addr := range []string{":8080", "0.0.0.0:8080", "[::]:8080", "192.0.2.1:8080"} {
		if load("--http-addr", addr) == nil || load("--otlp-grpc", addr) == nil || load("--otlp-http", addr) == nil {
			t.Errorf("%s was allowed without a token", addr)
		}
		if err := load("--http-addr", addr, "--allow-unauthenticated"); err != nil {
			t.Errorf("%s: %v", addr, err)
		}
	}
	t.Setenv("STRATUM_AUTH_TOKEN", "s3cret")
	if err := load("--http-addr", ":8080"); err != nil {
		t.Errorf("with a token: %v", err)
	}
}
