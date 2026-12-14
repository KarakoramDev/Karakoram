// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package supabase

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

type componentInventoryBackend struct {
	*testBackend
	member    string
	instances []infra.Container
	err       error
}

func (b *componentInventoryBackend) Containers(ctx context.Context, name string) ([]infra.Container, error) {
	if name == b.member {
		return b.instances, b.err
	}
	return b.testBackend.Containers(ctx, name)
}

func TestComponentReadinessRequiresEveryInstance(t *testing.T) {
	for _, failure := range []string{"unhealthy", "rest-database-unavailable", "native-error", "stale-config", "unreachable", "missing", "desired-increase", "extra-live-unhealthy", "inventory-error", "shared-address", "no-address"} {
		t.Run(failure, func(t *testing.T) {
			p, rc, backend := setupProvider(t)
			convergeProvider(t, p, rc)
			state, err := loadState(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			component := "auth"
			if failure == "rest-database-unavailable" {
				component = "rest"
			}
			m := state.Members[component]
			desired := rc.Cluster.Spec.Components.Extra[component]
			desired.Replicas = 2
			m.Replicas = 2
			if failure == "desired-increase" {
				m.Replicas = 1
			}
			if failure == "extra-live-unhealthy" {
				m.Replicas, desired.Replicas = 1, 1
			}
			rc.Cluster.Spec.Components.Extra[component] = desired
			if err := saveState(rc.Cluster, state); err != nil {
				t.Fatal(err)
			}
			a := newGatewayInstanceFixture(t, m.Name, m.ConfigVersion, nil)
			b := newGatewayInstanceFixture(t, m.Name, m.ConfigVersion, a.server.TLS.Clone())
			inventory := &componentInventoryBackend{testBackend: backend, member: m.Name, instances: []infra.Container{
				{ID: "allocation-a", Hostname: "gateway-a", Status: infra.ContainerRunning},
				{ID: "allocation-b", Hostname: "gateway-b", Status: infra.ContainerActive},
			}}
			rc.Backend = inventory
			rc.Agents = gatewayInstanceAgents{AgentDialer: rc.Agents, member: m.Name, instances: map[string]*gatewayInstanceFixture{"gateway-a": a, "gateway-b": b}}
			b.mu.Lock()
			switch failure {
			case "unhealthy", "extra-live-unhealthy":
				b.ready, b.message = false, "component health endpoint is unavailable"
			case "rest-database-unavailable":
				b.ready, b.message = false, "REST database/schema cache serving probe returned HTTP 503; inspect PostgREST and its PostgreSQL primary connectivity"
			case "native-error":
				b.unobservable = true
			case "stale-config":
				b.version--
			case "unreachable":
				inventory.instances[1].Hostname = "unreachable"
			case "missing", "desired-increase":
				inventory.instances = inventory.instances[:1]
			case "inventory-error":
				inventory.err = errors.New("inventory unavailable")
			case "shared-address":
				inventory.instances[1].Hostname = m.Name
			case "no-address":
				inventory.instances[1].Hostname = ""
			}
			b.mu.Unlock()
			status, err := p.Status(t.Context(), rc)
			if err != nil {
				t.Fatal(err)
			}
			if status.Phase == domain.PhaseReady {
				t.Fatal("healthy logical endpoint hid failed sibling")
			}
			found := false
			for _, member := range status.Members {
				if member.Name != m.Name {
					continue
				}
				found = true
				if member.Health || member.Agent.Message == "" {
					t.Fatalf("missing component diagnosis: %+v", member)
				}
				if (failure == "unhealthy" || failure == "rest-database-unavailable") && (!strings.Contains(member.Agent.Message, "allocation-b") || !strings.Contains(member.Agent.Message, b.message)) {
					t.Fatalf("native failure lost: %s", member.Agent.Message)
				}
			}
			if !found {
				t.Fatal("missing component member")
			}
			componentCondition := false
			for _, condition := range status.Conditions {
				if condition.Type == "ComponentsReady" && condition.Status == "False" && condition.Message != "" {
					componentCondition = true
				}
			}
			if !componentCondition {
				t.Fatal("missing current component condition")
			}
			b.mu.Lock()
			b.ready, b.message, b.version = true, "", m.ConfigVersion
			b.unobservable = false
			b.mu.Unlock()
			inventory.err = nil
			inventory.instances = []infra.Container{{ID: "allocation-a", Hostname: "gateway-a", Status: infra.ContainerRunning}, {ID: "allocation-b", Hostname: "gateway-b", Status: infra.ContainerActive}}
			if failure == "desired-increase" {
				// Model the infrastructure scale acknowledgement as well as
				// the newly visible instance's application acknowledgement.
				m.Replicas = desired.Replicas
				if err := saveState(rc.Cluster, state); err != nil {
					t.Fatal(err)
				}
			}
			status, err = p.Status(t.Context(), rc)
			if err != nil || status.Phase != domain.PhaseReady {
				t.Fatalf("healthy instances failed recovery: %s %v", status.Phase, err)
			}
		})
	}
}

func TestComponentBootstrapRequiresAllAppliedInstances(t *testing.T) {
	p, rc, backend := setupProvider(t)
	convergeProvider(t, p, rc)
	state, err := loadState(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	m := state.Members["auth"]
	m.Stage, m.Replicas = engine.ComponentDeployed, 2
	desired := rc.Cluster.Spec.Components.Extra["auth"]
	desired.Replicas = 2
	rc.Cluster.Spec.Components.Extra["auth"] = desired
	if err := saveState(rc.Cluster, state); err != nil {
		t.Fatal(err)
	}
	a := newGatewayInstanceFixture(t, m.Name, m.ConfigVersion, nil)
	b := newGatewayInstanceFixture(t, m.Name, m.ConfigVersion-1, a.server.TLS.Clone())
	rc.Backend = &componentInventoryBackend{testBackend: backend, member: m.Name, instances: []infra.Container{
		{ID: "allocation-a", Hostname: "gateway-a", Status: infra.ContainerRunning},
		{ID: "allocation-b", Hostname: "gateway-b", Status: infra.ContainerRunning},
	}}
	rc.Agents = gatewayInstanceAgents{AgentDialer: rc.Agents, member: m.Name, instances: map[string]*gatewayInstanceFixture{"gateway-a": a, "gateway-b": b}}
	if _, err := p.syncComponents(t.Context(), rc); err != nil {
		t.Fatal(err)
	}
	state, err = loadState(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	if state.Members["auth"].Stage == engine.ComponentJoined {
		t.Fatal("bootstrap joined on one instance's config acknowledgement")
	}
}

func TestRealtimeReadinessRequiresFullClusterMembership(t *testing.T) {
	current := engine.CurrentAgentBuild().Build
	for _, tc := range []struct {
		name       string
		build      string
		nodes      []int
		ready      bool
		message    string
		preCluster bool
	}{
		{name: "full", build: current, nodes: []int{3, 3, 3}, ready: true},
		{name: "partitioned", build: current, nodes: []int{3, 2, 3}, message: "realtime instance allocation-b is connected to 2 of 3 cluster nodes"},
		{name: "unreported", build: current, nodes: []int{3, 3, 0}, message: "realtime instance allocation-c has not reported cluster membership; its cluster keeper observation is missing or stale"},
		{name: "singleton", build: current, nodes: []int{1}, ready: true},
		// A clustered member whose instances do not report is not ready.
		{name: "old-build", build: "old-" + current, nodes: []int{0, 0, 0}, message: "realtime instance allocation-a has not reported cluster membership"},
		// Agents older than the running control plane still report membership;
		// a partition must not hide behind the build difference.
		{name: "old-build-partitioned", build: "old-" + current, nodes: []int{3, 2, 3}, message: "realtime instance allocation-b is connected to 2 of 3 cluster nodes"},
		// A member not yet redeployed into the cluster runs pre-cluster agents
		// that never report; local health decides so the agent upgrade, which
		// requires a ready member, can proceed.
		{name: "pre-cluster", build: "old-" + current, nodes: []int{0, 0}, ready: true, preCluster: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, rc, backend := setupProvider(t)
			m := &componentMember{Name: rc.Cluster.Name + codes["realtime"], Component: "realtime", Replicas: len(tc.nodes), RealtimeClustered: !tc.preCluster}
			desired := rc.Cluster.Spec.Components.Extra["realtime"]
			desired.Replicas = len(tc.nodes)
			rc.Cluster.Spec.Components.Extra["realtime"] = desired
			fixtures := map[string]*gatewayInstanceFixture{}
			var containers []infra.Container
			var tlsConfig *tls.Config
			for i, nodes := range tc.nodes {
				suffix := string(rune('a' + i))
				f := newGatewayInstanceFixture(t, m.Name, m.ConfigVersion, tlsConfig)
				if tlsConfig == nil {
					tlsConfig = f.server.TLS.Clone()
				}
				f.mu.Lock()
				f.build, f.clusterNodes = tc.build, nodes
				f.mu.Unlock()
				fixtures["gateway-"+suffix] = f
				containers = append(containers, infra.Container{ID: "allocation-" + suffix, Hostname: "gateway-" + suffix, Status: infra.ContainerRunning})
			}
			rc.Backend = &componentInventoryBackend{testBackend: backend, member: m.Name, instances: containers}
			rc.Agents = gatewayInstanceAgents{AgentDialer: rc.Agents, member: m.Name, instances: fixtures}
			status, err := componentStatus(t.Context(), rc, m)
			if err != nil {
				t.Fatal(err)
			}
			if status.Ready != tc.ready {
				t.Fatalf("ready=%v, want %v: %s", status.Ready, tc.ready, status.Message)
			}
			if !strings.Contains(status.Message, tc.message) || tc.message == "" && status.Message != "" {
				t.Fatalf("membership diagnosis %q, want %q", status.Message, tc.message)
			}
		})
	}
}
