// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

func TestPXCEvictedReplacementWaitsForFreshTargetStatus(t *testing.T) {
	p, rc, b := setupPXC(t)
	converge(t, p, rc, b)
	s, _ := load(rc.Cluster)
	target := s.data()[0].Name
	for _, m := range s.data()[:2] {
		status := b.native[m.Name]
		status.MemberState, status.MemberRole, status.GaleraEvicted = "Inconsistent", "", true
		b.native[m.Name] = status
	}
	b.leader = s.data()[2].Name
	status := b.native[b.leader]
	status.MemberRole = "PRIMARY"
	b.native[b.leader] = status
	failTarget := false
	failedReads := 0
	prior := b.action
	b.action = func(w http.ResponseWriter, r *http.Request, member string) bool {
		if failTarget && member == target && r.URL.Path == "/v1/mysql/status" {
			failedReads++
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(agentapi.ErrorResponse{Error: "target status temporarily unavailable"})
			return true
		}
		return prior != nil && prior(w, r, member)
	}
	payload, _ := json.Marshal(map[string]string{"member": target})
	op := &domain.Operation{ID: "replace-unobserved-target", Namespace: rc.Cluster.Namespace, Cluster: rc.Cluster.Name, Kind: domain.OperationReplaceMember, Phase: domain.PhasePending, Actor: "api", Payload: payload}
	db := rc.Store.(*store.Store)
	if err := db.EnqueueOperation(t.Context(), op); err != nil {
		t.Fatal(err)
	}
	// Sync observes two affirmative evictions and can complete normally.
	if _, err := p.Sync(t.Context(), rc); err != nil {
		t.Fatal(err)
	}
	if allowed, err := p.CanClaimOperation(rc.Cluster); err != nil || !allowed {
		t.Fatalf("claim refused: %v %v", allowed, err)
	}
	claimed, err := db.ClaimOperation(t.Context(), rc.Cluster.Ref())
	if err != nil {
		t.Fatal(err)
	}
	before, _ := load(rc.Cluster)
	services := len(b.services)
	failTarget = true
	result, err := p.RunOperation(t.Context(), rc, claimed)
	var remote *agentapi.HTTPError
	if !errors.Is(err, engine.ErrUnavailable) || !errors.As(err, &remote) || remote.StatusCode != http.StatusServiceUnavailable || !strings.Contains(err.Error(), target) {
		t.Fatalf("target observation failure was not retained as retryable: %v", err)
	}
	after, _ := load(rc.Cluster)
	if failedReads == 0 || after.Replacement != nil || len(after.data()) != 3 || after.NextIndex != before.NextIndex || len(b.services) != services || len(result.Checkpoint) != 0 {
		t.Fatalf("unobserved target allocated replacement state: reads=%d replacement=%+v checkpoint=%s", failedReads, after.Replacement, result.Checkpoint)
	}
	// A subsequent successful read must still enforce the multiple-eviction
	// prerequisite rather than inheriting permission from the failed read.
	failTarget = false
	if _, err := p.RunOperation(t.Context(), rc, claimed); err == nil || !strings.Contains(err.Error(), "also evicted by Galera") {
		t.Fatalf("retry bypassed remaining eviction: %v", err)
	}
	after, _ = load(rc.Cluster)
	if after.Replacement != nil || len(after.data()) != 3 {
		t.Fatal("retry allocated an uncertifiable joiner")
	}
}

func TestPXCConfirmedLossReplacementRefusesEvictedPeer(t *testing.T) {
	p, rc, b := setupPXC(t)
	converge(t, p, rc, b)
	s, _ := load(rc.Cluster)
	target, peer := s.data()[0], s.data()[1]
	target.ConfirmedVolumeLost = true
	if err := save(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	status := b.native[peer.Name]
	status.MemberState, status.MemberRole, status.GaleraEvicted = "Inconsistent", "", true
	b.native[peer.Name] = status
	targetReads := 0
	prior := b.action
	b.action = func(w http.ResponseWriter, r *http.Request, member string) bool {
		if member == target.Name && r.URL.Path == "/v1/mysql/status" {
			targetReads++
			http.Error(w, "confirmed lost target has no native status", http.StatusServiceUnavailable)
			return true
		}
		return prior != nil && prior(w, r, member)
	}
	payload, _ := json.Marshal(map[string]string{"member": target.Name})
	op := &domain.Operation{ID: "replace-lost-with-evicted-peer", Kind: domain.OperationReplaceMember, Phase: domain.PhaseRunning, Actor: "api", Payload: payload}
	services := len(b.services)
	result, err := p.RunOperation(t.Context(), rc, op)
	if !errors.Is(err, engine.ErrInvalid) || !strings.Contains(err.Error(), peer.Name) || !strings.Contains(err.Error(), "also evicted by Galera") {
		t.Fatalf("confirmed loss bypassed peer eviction proof: %v", err)
	}
	after, _ := load(rc.Cluster)
	if targetReads != 0 || after.Replacement != nil || len(after.data()) != 3 || after.NextIndex != s.NextIndex || len(b.services) != services || len(result.Checkpoint) != 0 {
		t.Fatalf("confirmed loss allocated an uncertifiable joiner: reads=%d replacement=%+v checkpoint=%s", targetReads, after.Replacement, result.Checkpoint)
	}
}
