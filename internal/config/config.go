package config

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"time"
)

// PeerConfig identifies a peer collector node in the cluster.
type PeerConfig struct {
	ID       string `json:"id"`
	HTTPAddr string `json:"http_addr"`
}

// AttributeRule defines a tail-sampling match rule on service name and/or attribute key/value.
type AttributeRule struct {
	Name    string `json:"name,omitempty"`
	Service string `json:"service,omitempty"`
	Key     string `json:"key,omitempty"`
	Value   string `json:"value,omitempty"`
}

// SamplerConfig controls tail-based sampling policies and buffering.
type SamplerConfig struct {
	DecisionWait       time.Duration   `json:"decision_wait"`
	DecisionTick       time.Duration   `json:"decision_tick"`
	MaxBufferedTraces  int             `json:"max_buffered_traces"`
	ErrorPolicy        bool            `json:"error_policy"`
	LatencyThresholdMs int64           `json:"latency_threshold_ms"`
	ProbabilisticRate  float64         `json:"probabilistic_rate"`
	RateLimitPerSec    float64         `json:"rate_limit_per_sec"`
	AttributeRules     []AttributeRule `json:"attribute_rules,omitempty"`
}

// UnmarshalJSON overlays data onto c, accepting durations as described at jsonDuration.
func (c *SamplerConfig) UnmarshalJSON(data []byte) error {
	type plain SamplerConfig // without this method
	return json.Unmarshal(data, &struct {
		*plain
		DecisionWait *jsonDuration `json:"decision_wait"`
		DecisionTick *jsonDuration `json:"decision_tick"`
	}{(*plain)(c), (*jsonDuration)(&c.DecisionWait), (*jsonDuration)(&c.DecisionTick)})
}

// StorageConfig controls Arrow buffering and Parquet segment flushing.
type StorageConfig struct {
	FlushInterval time.Duration `json:"flush_interval"`
	MaxBatchRows  int           `json:"max_batch_rows"`
	Compression   string        `json:"compression"`
	// Retention is how long data is kept after it was written to disk. Zero keeps it forever.
	Retention time.Duration `json:"retention,omitempty"`
	// Compaction merges small segments into larger ones.
	Compaction bool `json:"compaction,omitempty"`
}

// WALConfig controls the write-ahead log, which protects accepted data that is not in a segment yet.
type WALConfig struct {
	Enabled bool `json:"enabled"`
	// Sync is when the log is forced to disk: "always" before a request is answered, "none" when the
	// operating system decides, or an interval such as "1s".
	Sync string `json:"sync"`
	// MaxMiB bounds the size of the log. Data accepted beyond it is not protected.
	MaxMiB int `json:"max_mib"`
}

// SyncInterval returns the interval meant by c.Sync, which is zero for "always" and negative for
// "none".
func (c WALConfig) SyncInterval() (time.Duration, error) {
	switch strings.ToLower(strings.TrimSpace(c.Sync)) {
	case "always":
		return 0, nil
	case "none":
		return -1, nil
	}
	d, err := time.ParseDuration(c.Sync)
	if err != nil || d < time.Millisecond {
		return 0, fmt.Errorf("write-ahead log sync %q: want \"always\", \"none\" or an interval of at least 1ms", c.Sync)
	}
	return d, nil
}

// UnmarshalJSON overlays data onto c, accepting durations as described at jsonDuration.
func (c *StorageConfig) UnmarshalJSON(data []byte) error {
	type plain StorageConfig // without this method
	return json.Unmarshal(data, &struct {
		*plain
		FlushInterval *jsonDuration `json:"flush_interval"`
		Retention     *jsonDuration `json:"retention,omitempty"`
	}{(*plain)(c), (*jsonDuration)(&c.FlushInterval), (*jsonDuration)(&c.Retention)})
}

// jsonDuration reads a duration from a string such as "3s" or from a number of nanoseconds.
type jsonDuration time.Duration

func (d *jsonDuration) UnmarshalJSON(data []byte) error {
	if len(data) == 0 || data[0] != '"' {
		return json.Unmarshal(data, (*int64)(d))
	}
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = jsonDuration(v)
	return nil
}

const (
	// DefaultPeerFailureThreshold is how many health probes in a row a peer may fail before it is
	// removed from the hash ring.
	DefaultPeerFailureThreshold = 3
	// DefaultMemoryLimitMiB is the default for Config.MemoryLimitMiB.
	DefaultMemoryLimitMiB = 512
	// minMemoryLimitMiB leaves room for one OTLP request of the largest accepted size.
	minMemoryLimitMiB = 64
	defaultWALSync    = "1s"
	defaultWALMaxMiB  = 512
	minWALMaxMiB      = 16
	// minRetention catches a retention given in the wrong unit, which would delete everything.
	minRetention = time.Minute
)

// Config holds the full collector configuration.
type Config struct {
	NodeID       string        `json:"node_id"`
	SelfURL      string        `json:"self_url"`
	Peers        []PeerConfig  `json:"peers"`
	OTLPGRPCAddr string        `json:"otlp_grpc_addr"`
	OTLPHTTPAddr string        `json:"otlp_http_addr"`
	HTTPAddr     string        `json:"http_addr"`
	DataDir      string        `json:"data_dir"`
	Sampler      SamplerConfig `json:"sampler"`
	Storage      StorageConfig `json:"storage"`
	WAL          WALConfig     `json:"wal"`

	// PeerFailureThreshold is how many health probes in a row must fail before a peer is removed.
	PeerFailureThreshold int `json:"peer_failure_threshold"`
	// MemoryLimitMiB bounds the telemetry held in memory; more is refused until some is written.
	MemoryLimitMiB int `json:"memory_limit_mib"`

	// AuthToken is required from every client and sent to peers, so all nodes share it.
	AuthToken string `json:"auth_token,omitempty"`
	// AllowUnauthenticated permits listening beyond loopback without AuthToken.
	AllowUnauthenticated bool `json:"allow_unauthenticated,omitempty"`
	// TLSCertFile and TLSKeyFile turn on TLS for all listeners.
	TLSCertFile string `json:"tls_cert_file,omitempty"`
	TLSKeyFile  string `json:"tls_key_file,omitempty"`
	// TLSCAFile verifies peers' certificates instead of the system roots.
	TLSCAFile string `json:"tls_ca_file,omitempty"`
	// CORSOrigins lists other web origins that may call the query API.
	CORSOrigins []string `json:"cors_origins,omitempty"`
	// AllowedHosts lists further host names under which the query API may be reached without
	// AuthToken.
	AllowedHosts []string `json:"allowed_hosts,omitempty"`
}

// DefaultConfig returns sensible production-like defaults for a single-node collector.
func DefaultConfig() Config {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "node-1"
	}
	return Config{
		NodeID:       host,
		SelfURL:      "http://127.0.0.1:8080",
		Peers:        nil,
		OTLPGRPCAddr: "127.0.0.1:4317",
		OTLPHTTPAddr: "127.0.0.1:4318",
		HTTPAddr:     "127.0.0.1:8080",
		DataDir:      "./data",
		Sampler: SamplerConfig{
			DecisionWait:       3 * time.Second,
			DecisionTick:       250 * time.Millisecond,
			MaxBufferedTraces:  50000,
			ErrorPolicy:        true,
			LatencyThresholdMs: 500,
			ProbabilisticRate:  0.15,
			RateLimitPerSec:    0,
		},
		Storage: StorageConfig{
			FlushInterval: 15 * time.Second,
			MaxBatchRows:  4096,
			Compression:   "snappy",
			Compaction:    true,
		},
		WAL:                  WALConfig{Enabled: true, Sync: defaultWALSync, MaxMiB: defaultWALMaxMiB},
		PeerFailureThreshold: DefaultPeerFailureThreshold,
		MemoryLimitMiB:       DefaultMemoryLimitMiB,
	}
}

// LoadFromFile overlays JSON configuration onto the provided Config.
func (c *Config) LoadFromFile(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config file: %w", err)
	}
	if err := json.Unmarshal(data, c); err != nil {
		return fmt.Errorf("parse config file: %w", err)
	}
	return nil
}

// ParsePeers parses a comma-separated list of "id=http://host:port" peer specs.
func ParsePeers(raw string) ([]PeerConfig, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	peers := make([]PeerConfig, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		kv := strings.SplitN(p, "=", 2)
		if len(kv) != 2 || strings.TrimSpace(kv[0]) == "" || strings.TrimSpace(kv[1]) == "" {
			return nil, fmt.Errorf("invalid peer %q: expected id=http://host:port", p)
		}
		peers = append(peers, PeerConfig{
			ID:       strings.TrimSpace(kv[0]),
			HTTPAddr: strings.TrimRight(strings.TrimSpace(kv[1]), "/"),
		})
	}
	return peers, nil
}

// CheckExposure returns an error when a listener would accept unauthenticated clients from other
// machines without that having been asked for.
func (c *Config) CheckExposure() error {
	if c.AuthToken != "" || c.AllowUnauthenticated {
		return nil
	}
	for _, addr := range []string{c.OTLPGRPCAddr, c.OTLPHTTPAddr, c.HTTPAddr} {
		if !IsLoopback(addr) {
			return fmt.Errorf("refusing to listen on %s without authentication: set STRATUM_AUTH_TOKEN or --auth-token-file, listen on 127.0.0.1, or pass --allow-unauthenticated", addr)
		}
	}
	return nil
}

// CheckRetention returns an error when the retention looks like a mistake, since data deleted because
// of it cannot be brought back.
func (c *Config) CheckRetention() error {
	if r := c.Storage.Retention; r != 0 && r < minRetention {
		return fmt.Errorf("storage retention %v is below %v: give a duration such as \"168h\", or 0 to keep data forever", r, minRetention)
	}
	return nil
}

// IsLoopback reports whether listen address addr is reachable only from this machine.
func IsLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return strings.EqualFold(host, "localhost") || (ip != nil && ip.IsLoopback())
}

// Normalize validates and clamps config fields to safe ranges.
func (c *Config) Normalize() {
	if c.NodeID == "" {
		c.NodeID = "node-1"
	}
	if c.SelfURL != "" {
		c.SelfURL = strings.TrimRight(c.SelfURL, "/")
	}
	if c.HTTPAddr == "" {
		c.HTTPAddr = "127.0.0.1:8080"
	}
	if c.OTLPGRPCAddr == "" {
		c.OTLPGRPCAddr = "127.0.0.1:4317"
	}
	if c.OTLPHTTPAddr == "" {
		c.OTLPHTTPAddr = "127.0.0.1:4318"
	}
	if c.DataDir == "" {
		c.DataDir = "./data"
	}
	if c.Sampler.DecisionWait <= 0 {
		c.Sampler.DecisionWait = 3 * time.Second
	}
	if c.Sampler.DecisionTick <= 0 {
		c.Sampler.DecisionTick = 250 * time.Millisecond
	}
	if c.Sampler.MaxBufferedTraces <= 0 {
		c.Sampler.MaxBufferedTraces = 50000
	}
	if c.Sampler.ProbabilisticRate < 0 {
		c.Sampler.ProbabilisticRate = 0
	}
	if c.Sampler.ProbabilisticRate > 1 {
		c.Sampler.ProbabilisticRate = 1
	}
	if c.Sampler.LatencyThresholdMs < 0 {
		c.Sampler.LatencyThresholdMs = 0
	}
	if c.Sampler.RateLimitPerSec < 0 {
		c.Sampler.RateLimitPerSec = 0
	}
	if c.Storage.FlushInterval <= 0 {
		c.Storage.FlushInterval = 15 * time.Second
	}
	if c.Storage.MaxBatchRows <= 0 {
		c.Storage.MaxBatchRows = 4096
	}
	if c.WAL.Sync == "" {
		c.WAL.Sync = defaultWALSync
	}
	if c.WAL.MaxMiB <= 0 {
		c.WAL.MaxMiB = defaultWALMaxMiB
	}
	c.WAL.MaxMiB = max(c.WAL.MaxMiB, minWALMaxMiB)
	if c.PeerFailureThreshold <= 0 {
		c.PeerFailureThreshold = DefaultPeerFailureThreshold
	}
	if c.MemoryLimitMiB <= 0 {
		c.MemoryLimitMiB = DefaultMemoryLimitMiB
	}
	c.MemoryLimitMiB = max(c.MemoryLimitMiB, minMemoryLimitMiB)
	switch strings.ToLower(strings.TrimSpace(c.Storage.Compression)) {
	case "gzip":
		c.Storage.Compression = "gzip"
	case "none", "uncompressed":
		c.Storage.Compression = "none"
	default:
		c.Storage.Compression = "snappy"
	}
}
