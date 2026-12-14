// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

// The exact message v0.4.3 through v0.4.11 persisted for the birth stall.
const legacyPXCFormationStallBlock = "PXC formation GTID mapping certification blocked: PXC join admission made no native Synced/certification progress within five minutes; recover the stalled joiner before retrying; preserve member GTIDs and delete/re-create; a restart or full-backup acknowledgement does not repair SID mapping"

// Reproduces the state a v0.4.11 controller persisted when its client fence
// waited for an imported, never-deployed proxy: every data member joined and
// Synced, the birth admission covered all data members (FencedMembers was a
// copy of EmptyMembers), fence acquisition failed right after negotiation, the
// watchdog blocked before any probe, and terminal cleanup completed after the
// upgrade. Pass "negotiated" for the observed live record.
func legacyUndeployedProxyStall(t *testing.T, phase string) (*Core, *engine.Context, *fakeBackend, string) {
	t.Helper()
	p, rc, b := setupPXC(t)
	converge(t, p, rc, b)
	at := now(rc)
	rc.Clock = trafficRenewalClock{at: at}
	s, _ := load(rc.Cluster)
	proxy := s.find(rc.Cluster.Name + "mx")
	proxy.Stage, proxy.Initialized, proxy.DeployOp = "imported", false, nil
	proxy.RuntimeRecovery = engine.RuntimeRecovery{}
	proxy.ProxyRuntimeHash = ""
	b.deployed[proxy.Name] = false
	c := s.Formation.GTIDCertification
	c.EmptyMembers = map[string]bool{}
	for _, m := range s.data() {
		c.EmptyMembers[m.Name] = true
	}
	c.FencedMembers, c.Members, c.PreviousMapping = maps.Clone(c.EmptyMembers), nil, nil
	c.Checkpoint = backupCheckpoint{Step: "certify-blocked", GTIDCertification: &pxcRestoreCertification{Negotiated: true, Phase: "blocked", Attempts: map[string]int{}, CleanupComplete: true}}
	c.Blocked = legacyPXCFormationStallBlock
	stalled := at.Add(-time.Hour)
	c.StartedAt, c.LastProgressAt, c.JoinedCount, c.ProgressPhase = stalled, stalled, len(s.data()), phase
	s.RestoreGTIDFence = ""
	if err := save(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	prior := b.action
	b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
		if name == proxy.Name && !b.deployed[name] {
			http.Error(w, "proxy agent: no such host", http.StatusServiceUnavailable)
			return true
		}
		return prior(w, r, name)
	}
	return p, rc, b, proxy.Name
}

func TestPXCUndeployedProxyStallRetriesAfterUpgrade(t *testing.T) {
	for _, phase := range []string{"negotiated", "fence"} {
		t.Run(phase, func(t *testing.T) { testPXCUndeployedProxyStallRetry(t, phase) })
	}
}

func testPXCUndeployedProxyStallRetry(t *testing.T, phase string) {
	p, rc, b, proxy := legacyUndeployedProxyStall(t, phase)
	s, _ := load(rc.Cluster)
	blocked := s.Formation.GTIDCertification
	ready := false
	for i := 0; i < 80 && !ready; i++ {
		b.apply(t, p, rc)
		if _, err := p.Sync(t.Context(), rc); err != nil {
			t.Fatalf("sync %d: the pre-upgrade proxy stall stayed blocked: %v", i, err)
		}
		s, _ = load(rc.Cluster)
		c := s.Formation.GTIDCertification
		if c.Sequence != blocked.Sequence+1 || c.Blocked != "" {
			t.Fatalf("stall was not retried exactly once: sequence=%d blocked=%q", c.Sequence, c.Blocked)
		}
		if len(c.EmptyMembers) != 0 {
			t.Fatal("retry restored the data-discard admission of the original empty members")
		}
		status, err := p.Status(t.Context(), rc)
		if err != nil {
			t.Fatal(err)
		}
		ready = status.Phase == domain.PhaseReady && b.deployed[proxy] &&
			c.Checkpoint.GTIDCertification != nil && c.Checkpoint.GTIDCertification.Certified && s.RestoreGTIDFence == ""
	}
	if !ready {
		t.Fatal("cluster did not certify, deploy its proxy and become Ready")
	}
	cfg, err := p.MemberConfig(t.Context(), rc, proxy)
	if err != nil || len(cfg.DesiredProcesses) != 1 || cfg.DesiredProcesses[0] != "proxysql" {
		t.Fatalf("certified proxy was not released: %v", err)
	}
	// Later reconciles keep the certified mapping and never open another retry.
	for i := range 5 {
		b.apply(t, p, rc)
		if _, err := p.Sync(t.Context(), rc); err != nil {
			t.Fatalf("sync %d after recovery: %v", i, err)
		}
	}
	s, _ = load(rc.Cluster)
	if c := s.Formation.GTIDCertification; c.Sequence != blocked.Sequence+1 || !c.Checkpoint.GTIDCertification.Certified {
		t.Fatalf("recovered certification changed on later reconciles: %+v", c)
	}
	condition, _ := pxcFormationMappingCondition(s)
	if condition.Status != "True" {
		t.Fatalf("recovered mapping condition: %+v", condition)
	}
}

// A retry that stalls again is recorded by the current controller and is not
// retried a second time.
func TestPXCUndeployedProxyStallRetriesOnlyOnce(t *testing.T) {
	p, rc, b, _ := legacyUndeployedProxyStall(t, "negotiated")
	s, _ := load(rc.Cluster)
	blocked := s.Formation.GTIDCertification
	stalled := s.data()[1].Name
	prior := b.action
	b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
		if name == stalled && r.URL.Path == "/v1/mysql/"+myspec.ActionGaleraStatus {
			http.Error(w, "galera status unavailable", http.StatusServiceUnavailable)
			return true
		}
		return prior(w, r, name)
	}
	retried := false
	for i := 0; i < 20 && !retried; i++ {
		b.apply(t, p, rc)
		_, _ = p.Sync(t.Context(), rc)
		s, _ = load(rc.Cluster)
		c := s.Formation.GTIDCertification
		retried = c.Sequence == blocked.Sequence+1 && !c.StartedAt.IsZero()
	}
	if !retried {
		t.Fatal("pre-upgrade proxy stall was not retried")
	}
	reblocked := 0
	for i := range 20 {
		rc.Clock = trafficRenewalClock{at: now(rc).Add(pxcFormationAdmissionTimeout + time.Minute)}
		b.apply(t, p, rc)
		_, err := p.Sync(t.Context(), rc)
		s, _ = load(rc.Cluster)
		c := s.Formation.GTIDCertification
		if c.Sequence != blocked.Sequence+1 {
			t.Fatalf("sync %d: a stall recorded after the fix was retried again", i)
		}
		if c.Blocked != "" {
			reblocked++
		} else if reblocked > 0 {
			t.Fatalf("sync %d: repeated stall was unblocked", i)
		}
		if reblocked > 1 && (err == nil || !c.DeployedProxyFence) {
			t.Fatalf("sync %d: repeated stall did not stay blocked: %v", i, err)
		}
	}
	if reblocked < 2 {
		t.Fatal("retried certification did not stall again")
	}
}

// Blocks that carry GTID evidence, a deployed proxy, or the current
// controller's marker are not the undeployed-proxy stall and stay blocked.
func TestPXCFormationBlockWithOtherCauseStaysBlocked(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(s *state, c *pxcFormationCertification, b *fakeBackend)
	}{
		{"diverged-history", func(s *state, c *pxcFormationCertification, b *fakeBackend) {
			c.Blocked = pxcFormationBlockedMessage("members share an active SID mapping but their frozen executed histories differ")
			c.ProgressPhase = "compare"
			proof := c.Checkpoint.GTIDCertification
			proof.Round, proof.Before, proof.Probe = 1, map[string]myspec.GaleraStatusResponse{s.Formation.Seed: {}}, &myspec.GaleraStatusResponse{}
			proof.Evidence = []pxcRestoreGTIDEvidence{{Round: 1, Mapping: map[string]string{s.Formation.Seed: "sid"}}}
		}},
		{"stall-after-probe", func(s *state, c *pxcFormationCertification, b *fakeBackend) {
			c.ProgressPhase = "compare"
			proof := c.Checkpoint.GTIDCertification
			proof.Round, proof.Before, proof.Probe = 1, map[string]myspec.GaleraStatusResponse{s.Formation.Seed: {}}, &myspec.GaleraStatusResponse{}
		}},
		{"stall-after-sst-remedy", func(s *state, c *pxcFormationCertification, b *fakeBackend) {
			c.Checkpoint.GTIDCertification.Attempts = map[string]int{s.data()[1].Name: 1}
		}},
		{"proxy-deployed", func(s *state, c *pxcFormationCertification, b *fakeBackend) {
			var proxy *member
			for _, m := range s.Members {
				if m.Role == "proxy" {
					proxy = m
				}
			}
			proxy.Stage, proxy.Initialized = "joined", true
			proxy.RuntimeRecovery = engine.RuntimeRecovery{Deployed: true}
			b.deployed[proxy.Name] = true
		}},
		{"recorded-by-current-controller", func(s *state, c *pxcFormationCertification, b *fakeBackend) {
			c.DeployedProxyFence = true
		}},
		{"rolling-in-flight", func(s *state, c *pxcFormationCertification, b *fakeBackend) {
			var order []string
			for _, m := range s.data() {
				order = append(order, m.Name)
			}
			s.Rolling = &rollingState{From: s.data()[0].Version, To: s.data()[0].Version, Order: order, Stage: "prepare"}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, rc, b, _ := legacyUndeployedProxyStall(t, "negotiated")
			s, _ := load(rc.Cluster)
			tc.mutate(s, s.Formation.GTIDCertification, b)
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			want := *s.Formation.GTIDCertification
			for i := range 5 {
				b.apply(t, p, rc)
				_, err := p.Sync(t.Context(), rc)
				if err == nil || !strings.Contains(err.Error(), "GTID mapping certification blocked") {
					t.Fatalf("sync %d: block was lifted: %v", i, err)
				}
			}
			s, _ = load(rc.Cluster)
			c := s.Formation.GTIDCertification
			if c.Sequence != want.Sequence || c.Owner != want.Owner || c.Blocked != want.Blocked || c.DeployedProxyFence != want.DeployedProxyFence || len(c.EmptyMembers) != len(want.EmptyMembers) {
				t.Fatalf("block was rewritten: %+v", c)
			}
			if condition, _ := pxcFormationMappingCondition(s); condition.Reason != "GTIDMappingCertificationBlocked" {
				t.Fatalf("blocked condition: %+v", condition)
			}
		})
	}
}
