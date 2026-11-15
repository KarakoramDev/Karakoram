// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
)

func TestStatusBeforeMemberImport(t *testing.T) {
	for _, provider := range []string{"mysql", "pxc"} {
		t.Run(provider, func(t *testing.T) {
			var p *Core
			var rc *engine.Context
			if provider == "pxc" {
				p, rc, _ = setupPXC(t)
			} else {
				p, rc, _ = setup(t, "group")
			}
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			s.allocate(rc.Cluster)
			if err = save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			status, err := p.Status(t.Context(), rc)
			if err != nil {
				t.Fatalf("planned members must not fail availability observation: %v", err)
			}
			if status.Phase == domain.PhaseReady || len(status.Members) != len(s.Members) || len(status.Members) == 0 {
				t.Fatalf("incomplete planned-member observation: %+v", status)
			}
			for _, member := range status.Members {
				if member.Health || member.PlacementGroup != "" {
					t.Fatalf("unimported member reported healthy or placed: %+v", member)
				}
			}
		})
	}
}

func TestCreateWithUnimportedProxyObservation(t *testing.T) {
	for _, provider := range []string{"mysql", "pxc"} {
		t.Run(provider, func(t *testing.T) {
			var p *Core
			var rc *engine.Context
			var b *fakeBackend
			if provider == "pxc" {
				p, rc, b = setupPXC(t)
			} else {
				p, rc, b = setup(t, "single")
				proxy := rc.Cluster.Spec.Components.Extra["proxy"]
				proxy.Replicas = 1
				rc.Cluster.Spec.Components.Extra["proxy"] = proxy
			}
			// converge observes status after every provisioning checkpoint.
			// The strict fake rejects Containers for any unimported service.
			converge(t, p, rc, b)
		})
	}
}

func TestStatusEncryptionFencesNativeOnline(t *testing.T) {
	for _, topology := range []string{"single", "group", "pxc"} {
		t.Run(topology, func(t *testing.T) {
			var p *Core
			var rc *engine.Context
			var b *fakeBackend
			if topology == "pxc" {
				p, rc, b = setupPXC(t)
			} else {
				p, rc, b = setup(t, topology)
			}
			converge(t, p, rc, b)
			members, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			base := b.action
			var report *agentapi.EncryptionStatus
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if r.URL.Path == "/v1/status" {
					memberReport := report
					if member := members.find(name); member != nil && member.Role != "data" {
						memberReport = nil
					}
					json.NewEncoder(w).Encode(agentapi.Status{
						Agent: b.agentBuild, ConfigVersion: b.applied[name], Encryption: memberReport,
						MySQLRestoreCertification: true,
						Processes:                 map[string]agentapi.ProcessStatus{"mysqld": {PID: 1}, "proxysql": {PID: 1}},
					})
					return true
				}
				return base != nil && base(w, r, name)
			}
			rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{Mode: "manual"}
			rc.Encryption = memberEncryptionSource{config: &agentapi.EncryptionConfig{Mode: "manual", ClusterUID: "cluster", Active: "cluster-1"}}
			for _, state := range []string{"missing", "", "unknown", encryption.StateLocked, encryption.StateUnlocking, encryption.StateKMSUnreachable, encryption.StateKeyMismatch, encryption.StateUnlocked} {
				t.Run(state, func(t *testing.T) {
					report = &agentapi.EncryptionStatus{State: state}
					if state == "missing" {
						report = nil
					}
					status, err := p.Status(t.Context(), rc)
					if err != nil {
						t.Fatal(err)
					}
					ready := state == encryption.StateUnlocked
					if (status.Phase == domain.PhaseReady) != ready {
						t.Fatalf("phase=%s with encryption=%q", status.Phase, state)
					}
					foundWriter := false
					for _, condition := range status.Conditions {
						if condition.Type == "WriterReady" {
							foundWriter = true
							if (condition.Status == "True") != ready || !ready && condition.Message != "" {
								t.Fatalf("writer eligible with encryption=%q: %+v", state, condition)
							}
						}
					}
					if !foundWriter {
						t.Fatal("missing writer condition")
					}
					for _, member := range status.Members {
						memberReady := ready || member.Role == "proxy"
						if member.Health != memberReady || !member.Agent.Healthy {
							t.Fatalf("native ONLINE bypassed encryption fence: %+v", member)
						}
					}
				})
			}
		})
	}
}
