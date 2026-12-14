// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package supabase

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine/supabase/sbspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

type forwarderFamilyBackend struct {
	infra.Backend
	family string
}

func (b forwarderFamilyBackend) Layout() infra.Layout {
	layout := b.Backend.Layout()
	layout.PrivateAddressFamily = b.family
	return layout
}

func TestForwarderAddressFamilyMemberConfig(t *testing.T) {
	for _, family := range []string{"", infra.AddressFamilyIPv4, infra.AddressFamilyIPv6} {
		t.Run("family="+family, func(t *testing.T) {
			p, rc, _ := setupProvider(t)
			rc.Backend = forwarderFamilyBackend{Backend: rc.Backend, family: family}
			convergeProvider(t, p, rc)
			config, err := p.MemberConfig(context.Background(), rc, "demoau")
			if err != nil {
				t.Fatal(err)
			}
			var spec sbspec.Spec
			if err := json.Unmarshal(config.EngineSpec, &spec); err != nil {
				t.Fatal(err)
			}
			if spec.DatabaseIPv6 != (family != infra.AddressFamilyIPv4) {
				t.Fatal("component forwarding family disagrees with the backend's database HBA family")
			}
		})
	}
}

func TestRealtimeReplicaAdmission(t *testing.T) {
	for _, replicas := range []int{-1, 0, 1, 2, 5, 6} {
		p, rc, _ := setupProvider(t)
		component := rc.Cluster.Spec.Components.Extra["realtime"]
		component.Replicas = replicas
		rc.Cluster.Spec.Components.Extra["realtime"] = component
		for _, old := range []*domain.Cluster{nil, rc.Cluster} {
			err := p.Validate(context.Background(), old, rc.Cluster)
			if replicas < 0 || replicas > 5 {
				if err == nil || !strings.Contains(err.Error(), "realtime replicas must be 0..5") {
					t.Fatalf("replicas=%d create=%v: expected component bound, got %v", replicas, old == nil, err)
				}
			} else if err != nil {
				t.Fatalf("replicas=%d: %v", replicas, err)
			}
		}
		// Multi-node Realtime is admitted only where the backend scales horizontally.
		if got := slices.Contains(p.RequiredCapabilities(rc.Cluster.Spec), "horizontalScaling"); got != (replicas > 1) {
			t.Fatalf("replicas=%d: horizontalScaling required=%v", replicas, got)
		}
		for _, topology := range p.Describe().Topologies {
			if component := topology.Components["realtime"]; component.MaxReplicas != 5 {
				t.Fatalf("provider catalog advertises Realtime MaxReplicas=%d", component.MaxReplicas)
			}
		}
		for _, preset := range p.Describe().Presets {
			if preset.Components.Extra["realtime"].Replicas > 1 {
				t.Fatalf("%s preset enables multi-node Realtime by default", preset.Name)
			}
		}
	}
}

// Until the agent rollout redeploys a pre-cluster Realtime member, added
// instances would run as independent singleton nodes.
func TestRealtimeScaleOutRequiresClusteredMember(t *testing.T) {
	p, rc, _ := setupProvider(t)
	component := rc.Cluster.Spec.Components.Extra["realtime"]
	component.Replicas = 1
	rc.Cluster.Spec.Components.Extra["realtime"] = component
	convergeProvider(t, p, rc)
	for _, clustered := range []bool{false, true} {
		s, err := loadState(rc.Cluster)
		if err != nil {
			t.Fatal(err)
		}
		s.Members["realtime"].RealtimeClustered = clustered
		if err := saveState(rc.Cluster, s); err != nil {
			t.Fatal(err)
		}
		old := *rc.Cluster
		next := old
		next.Spec.Components.Extra = maps.Clone(old.Spec.Components.Extra)
		component := next.Spec.Components.Extra["realtime"]
		component.Replicas = 3
		next.Spec.Components.Extra["realtime"] = component
		err = p.Validate(t.Context(), &old, &next)
		if clustered != (err == nil) {
			t.Fatalf("clustered=%v: scale-out admission %v", clustered, err)
		}
		if !clustered && !strings.Contains(err.Error(), "upgrade-agents") {
			t.Fatalf("pre-cluster refusal does not name the agent rollout: %v", err)
		}
	}
}

func TestRealtimeClusterPortsArePrivate(t *testing.T) {
	p, rc, _ := setupProvider(t)
	for _, component := range []string{"realtime", "auth"} {
		runtime, err := p.runtimeSpec(rc, &componentMember{Name: rc.Cluster.Name + codes[component], Component: component})
		if err != nil {
			t.Fatal(err)
		}
		cluster := 0
		for _, port := range runtime.Ports {
			if port.Port == sbspec.RealtimeDistributionPort || port.Port == sbspec.RealtimeRPCPort {
				if port.Protocol != "tcp" || port.HTTP {
					t.Fatalf("Realtime cluster port %+v must be private TCP, never HTTP", port)
				}
				cluster++
			}
		}
		if want := map[string]int{"realtime": 2}[component]; cluster != want {
			t.Fatalf("%s declares %d Realtime cluster ports, want %d", component, cluster, want)
		}
	}
}
