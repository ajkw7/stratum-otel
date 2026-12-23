package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func load(t *testing.T, raw string) (Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	err := cfg.LoadFromFile(path)
	return cfg, err
}

func TestDurationsAreStringsOrNanoseconds(t *testing.T) {
	cfg, err := load(t, `{
		"sampler": {"decision_wait": "1m30s", "decision_tick": 100000000, "probabilistic_rate": 0.5},
		"storage": {"flush_interval": "2s"}
	}`)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Sampler.DecisionWait != 90*time.Second || cfg.Sampler.DecisionTick != 100*time.Millisecond ||
		cfg.Storage.FlushInterval != 2*time.Second {
		t.Errorf("durations: %+v %+v", cfg.Sampler, cfg.Storage)
	}
	if cfg.Sampler.ProbabilisticRate != 0.5 || !cfg.Sampler.ErrorPolicy || cfg.Storage.MaxBatchRows != 4096 {
		t.Errorf("the other fields must be read, or keep their defaults: %+v %+v", cfg.Sampler, cfg.Storage)
	}

	for _, bad := range []string{`"3"`, `"soon"`, `""`, `true`, `1.5`} {
		if _, err := load(t, `{"sampler": {"decision_wait": `+bad+`}}`); err == nil {
			t.Errorf("%s was accepted", bad)
		}
	}
}

// The query API returns this struct, so its output must not change.
func TestDurationsAreWrittenAsNanoseconds(t *testing.T) {
	data, err := json.Marshal(StorageConfig{FlushInterval: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"flush_interval":2000000000,"max_batch_rows":0,"compression":""}`; string(data) != want {
		t.Errorf("got %s, want %s", data, want)
	}
}
