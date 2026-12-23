package sampler

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
)

const (
	// versionsKey holds the versions in the file of saved policies, next to the settings. Earlier
	// versions of the collector ignore it, and files written by them do not have it.
	versionsKey = "_versions"
	// maxPolicyCounter leaves room for more changes, whatever a peer sends.
	maxPolicyCounter = 1 << 62
)

// PolicyVersion orders the changes of a setting. A change gets a higher counter than all changes its
// node knows of, so a later change wins over those it was based on. Changes made at the same time on
// nodes that did not know of each other are ordered by node, so that all nodes agree.
type PolicyVersion struct {
	Counter uint64 `json:"counter"`
	Node    string `json:"node"`
}

// SharedSetting is the value of a setting with its version. A zero counter marks one saved before
// versions existed: it applies to this node only and loses against any other.
type SharedSetting struct {
	Value   json.RawMessage `json:"value"`
	Version PolicyVersion   `json:"version"`
}

func (s SharedSetting) newerThan(other SharedSetting) bool {
	return cmp.Or(
		cmp.Compare(s.Version.Counter, other.Version.Counter),
		cmp.Compare(s.Version.Node, other.Version.Node),
		// The same version twice means that a node lost its file and began to count again.
		bytes.Compare(s.Value, other.Value),
	) > 0
}

// SharedPolicies holds the settings changed at runtime by JSON key. Nodes that exchange theirs with
// Merge end up with the same ones, in whatever order that happens.
type SharedPolicies map[string]SharedSetting

// Change returns the policies after a change made on the given node.
func (p SharedPolicies) Change(change PolicyChange, node string) SharedPolicies {
	version := PolicyVersion{Counter: 1, Node: node}
	for _, setting := range p {
		version.Counter = max(version.Counter, setting.Version.Counter+1)
	}
	out := p.clone()
	for key, value := range change {
		out[key] = SharedSetting{Value: compactJSON(value), Version: version}
	}
	return out
}

// Merge returns the newest settings of both, and those of them that are not from p.
func (p SharedPolicies) Merge(other SharedPolicies) (SharedPolicies, PolicyChange, error) {
	out := p.clone()
	won := PolicyChange{}
	for key, setting := range other {
		if setting.Version.Counter == 0 || setting.Version.Counter > maxPolicyCounter || len(setting.Value) == 0 || key == versionsKey {
			return nil, nil, fmt.Errorf("setting %q has no valid version or value", key)
		}
		setting.Value = compactJSON(setting.Value)
		if own, ok := p[key]; !ok || setting.newerThan(own) {
			out[key] = setting
			won[key] = setting.Value
		}
	}
	return out, won, nil
}

// Versioned returns the settings that may be sent to other nodes.
func (p SharedPolicies) Versioned() SharedPolicies {
	out := p.clone()
	maps.DeleteFunc(out, func(_ string, s SharedSetting) bool { return s.Version.Counter == 0 })
	return out
}

func (p SharedPolicies) clone() SharedPolicies {
	out := make(SharedPolicies, len(p))
	maps.Copy(out, p)
	return out
}

// compactJSON removes insignificant space, so that equal values compare as equal.
func compactJSON(raw json.RawMessage) json.RawMessage {
	var buf bytes.Buffer
	if json.Compact(&buf, raw) != nil {
		return raw
	}
	return buf.Bytes()
}

// LoadSharedPolicies returns the policies saved at path, which are none if there is no such file.
func LoadSharedPolicies(path string) (SharedPolicies, error) {
	change, err := LoadSavedPolicies(path)
	if err != nil {
		return nil, err
	}
	var file struct {
		Versions map[string]PolicyVersion `json:"_versions"`
	}
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("read saved sampling policies: %w", err)
	}
	if len(data) > 0 {
		if err := json.Unmarshal(data, &file); err != nil {
			return nil, fmt.Errorf("parse saved sampling policies in %s: %w", path, err)
		}
	}
	out := make(SharedPolicies, len(change))
	for key, value := range change {
		out[key] = SharedSetting{Value: compactJSON(value), Version: file.Versions[key]}
	}
	return out, nil
}

// Save writes the policies to path such that a crash leaves either the old or the new ones.
func (p SharedPolicies) Save(path string) error {
	file := make(map[string]any, len(p)+1)
	versions := make(map[string]PolicyVersion)
	for key, setting := range p {
		file[key] = setting.Value
		if setting.Version.Counter > 0 {
			versions[key] = setting.Version
		}
	}
	file[versionsKey] = versions
	data, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return err
	}
	if err := replaceFile(path, append(data, '\n')); err != nil {
		return fmt.Errorf("save sampling policies: %w", err)
	}
	return nil
}
