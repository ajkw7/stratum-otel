package sampler

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/stratum-otel/collector/internal/config"
)

// PolicyChange holds the settings to change by JSON key; the others keep their value.
type PolicyChange map[string]json.RawMessage

// ParsePolicyChange reads a change from a JSON object with the keys of config.SamplerConfig.
func ParsePolicyChange(data []byte) (PolicyChange, error) {
	var raw PolicyChange
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	change := make(PolicyChange, len(raw))
	for key, value := range raw {
		if key == versionsKey {
			continue
		}
		key = strings.ToLower(key) // encoding/json ignores case too
		if string(value) == "null" && key != "attribute_rules" {
			continue // leaves the setting as it is
		}
		change[key] = value
	}
	return change, nil
}

// Apply returns cfg with the change made. It shares no memory with cfg that the change touches.
func (c PolicyChange) Apply(cfg config.SamplerConfig) (config.SamplerConfig, error) {
	if _, ok := c["attribute_rules"]; ok {
		cfg.AttributeRules = nil // decoding would write into the slice in use
	}
	data, err := json.Marshal(c)
	if err != nil {
		return cfg, err
	}
	return cfg, json.Unmarshal(data, &cfg)
}

// LoadSavedPolicies returns the changes saved at path, which are none if there is no such file.
func LoadSavedPolicies(path string) (PolicyChange, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read saved sampling policies: %w", err)
	}
	change, err := ParsePolicyChange(data)
	if err != nil {
		return nil, fmt.Errorf("parse saved sampling policies in %s: %w", path, err)
	}
	return change, nil
}

// replaceFile writes data to path such that a crash leaves either the old or the new content.
func replaceFile(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}
