package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/stratum-otel/collector/internal/cluster"
	"github.com/stratum-otel/collector/internal/sampler"
)

const (
	policySyncPath = "/internal/v1/policies"
	// maxSharedPolicyBytes is larger than maxPolicyBytes because the settings of several changes add
	// up.
	maxSharedPolicyBytes = 8 * maxPolicyBytes
)

// policySync runs the exchange of sampling policies with the peers.
type policySync struct {
	client   *http.Client
	wake     chan struct{}
	ctx      context.Context
	stopLoop context.CancelFunc
	wg       *sync.WaitGroup

	failing map[string]bool // peers whose last exchange failed; used by the loop only
}

func newPolicySync(peers *cluster.Manager) policySync {
	ctx, cancel := context.WithCancel(context.Background())
	return policySync{
		client: peers.PeerClient(3 * time.Second), wake: make(chan struct{}, 1),
		ctx: ctx, stopLoop: cancel, wg: &sync.WaitGroup{}, failing: make(map[string]bool),
	}
}

// request makes the loop run an exchange now.
func (p *policySync) request() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *policySync) stop() {
	p.stopLoop()
	p.wg.Wait()
}

// StartPolicySync exchanges sampling policies with all healthy peers now, after each change made on
// this node, and every interval. The last catches up with whatever was missed while a node was away.
// Stop ends it.
func (s *Server) StartPolicySync(interval time.Duration) {
	s.policySync.wg.Add(1)
	go func() {
		defer s.policySync.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			s.syncPolicies()
			select {
			case <-s.policySync.ctx.Done():
				return
			case <-s.policySync.wake:
			case <-ticker.C:
			}
		}
	}()
}

// syncPolicies does one exchange with each healthy peer.
func (s *Server) syncPolicies() {
	peers := s.clusterMgr.HealthyRemotePeers()
	errs := make([]error, len(peers))
	var wg sync.WaitGroup
	for i, peer := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = s.syncPoliciesWith(peer)
		}()
	}
	wg.Wait()
	for i, peer := range peers {
		if errs[i] != nil && !s.policySync.failing[peer.ID] && s.policySync.ctx.Err() == nil {
			log.Printf("api: sampling policies are not shared with %s: %v", peer.ID, errs[i])
		}
		s.policySync.failing[peer.ID] = errs[i] != nil
	}
}

// syncPoliciesWith sends this node's policies to a peer, which answers with the result of merging
// them with its own.
func (s *Server) syncPoliciesWith(peer cluster.NodeInfo) error {
	s.policyMu.Lock()
	body, err := json.Marshal(s.policies.Versioned())
	s.policyMu.Unlock()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(s.policySync.ctx, http.MethodPost, peer.HTTPAddr+policySyncPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.policySync.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("it answered %s", resp.Status)
	}
	var theirs sampler.SharedPolicies
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxSharedPolicyBytes)).Decode(&theirs); err != nil {
		return fmt.Errorf("decode its policies: %w", err)
	}
	_, err = s.mergePolicies(theirs)
	return err
}

// handlePolicySync merges the policies sent by a peer and answers with the result.
func (s *Server) handlePolicySync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	defer r.Body.Close()
	var theirs sampler.SharedPolicies
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxSharedPolicyBytes)).Decode(&theirs); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("decode policies: %v", err))
		return
	}
	if status, err := s.mergePolicies(theirs); err != nil {
		writeError(w, status, err.Error())
		return
	}
	s.policyMu.Lock()
	result := s.policies.Versioned()
	s.policyMu.Unlock()
	writeJSON(w, http.StatusOK, result)
}

// mergePolicies takes over the settings that are newer than this node's. status is for the response
// if it fails.
func (s *Server) mergePolicies(theirs sampler.SharedPolicies) (status int, err error) {
	s.policyMu.Lock()
	defer s.policyMu.Unlock()
	merged, won, err := s.policies.Merge(theirs)
	if err != nil {
		return http.StatusBadRequest, err
	}
	if len(won) == 0 {
		return http.StatusOK, nil
	}
	return s.applyPolicies(merged, won)
}

// applyPolicies saves policies and puts change, which is what is new in them, into use. If it fails
// nothing has changed. s.policyMu must be held.
func (s *Server) applyPolicies(policies sampler.SharedPolicies, change sampler.PolicyChange) (status int, err error) {
	cfg, err := change.Apply(s.sampler.Stats().Config)
	if err != nil {
		return http.StatusBadRequest, fmt.Errorf("decode policies: %w", err)
	}
	if s.savedPolicyPath != "" {
		if err := policies.Save(s.savedPolicyPath); err != nil {
			return http.StatusInternalServerError, fmt.Errorf("policies not changed: %w", err)
		}
	}
	s.sampler.UpdatePolicies(cfg)
	s.policies = policies
	return http.StatusOK, nil
}
