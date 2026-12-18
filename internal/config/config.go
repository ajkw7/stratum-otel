package config

import (
	"encoding/json"
	"fmt"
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

// StorageConfig controls Arrow buffering and Parquet segment flushing.
type StorageConfig struct {
	FlushInterval time.Duration `json:"flush_interval"`
	MaxBatchRows  int           `json:"max_batch_rows"`
	Compression   string        `json:"compression"`
}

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
		OTLPGRPCAddr: ":4317",
		OTLPHTTPAddr: ":4318",
		HTTPAddr:     ":8080",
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
		},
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

// Normalize validates and clamps config fields to safe ranges.
func (c *Config) Normalize() {
	if c.NodeID == "" {
		c.NodeID = "node-1"
	}
	if c.SelfURL != "" {
		c.SelfURL = strings.TrimRight(c.SelfURL, "/")
	}
	if c.HTTPAddr == "" {
		c.HTTPAddr = ":8080"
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
	switch strings.ToLower(strings.TrimSpace(c.Storage.Compression)) {
	case "gzip":
		c.Storage.Compression = "gzip"
	case "none", "uncompressed":
		c.Storage.Compression = "none"
	default:
		c.Storage.Compression = "snappy"
	}
}
