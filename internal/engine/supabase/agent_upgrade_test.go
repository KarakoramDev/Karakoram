// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package supabase

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/nativeartifacts"
	"github.com/KarakoramDev/Karakoram/internal/engine/supabase/sbspec"
	"github.com/KarakoramDev/Karakoram/internal/infra"
)

type agentRolloutBackend struct {
	*testBackend
	names []string
}

func (b *agentRolloutBackend) Deploy(ctx context.Context, name string, d infra.Deployment) (infra.Op, error) {
	op, e := b.testBackend.Deploy(ctx, name, d)
	if e == nil {
		b.names = append(b.names, name)
		b.agentBuilds[name] = engine.CurrentAgentBuild().Build
	}
	return op, e
}
func TestAgentRolloutCoreBeforeComponentsAndResume(t *testing.T) {
	for _, include := range []bool{false, true} {
		t.Run(map[bool]string{false: "skip", true: "include"}[include], func(t *testing.T) {
			p, rc, b := setupProvider(t)
			convergeProvider(t, p, rc)
			s, e := loadState(rc.Cluster)
			if e != nil {
				t.Fatal(e)
			}
			b.agentBuilds = map[string]string{}
			for name := range b.deployed {
				b.agentBuilds[name] = "old"
			}
			b.agentBuilds[s.Members["auth"].Name] = engine.CurrentAgentBuild().Build
			before := map[string]string{}
			components := map[string]bool{}
			for _, m := range s.Members {
				before[m.Name] = m.Version
				components[m.Name] = true
			}
			wrapped := &agentRolloutBackend{testBackend: b}
			rc.Backend = wrapped
			payload, _ := json.Marshal(engine.AgentUpgradePayload{TargetBuild: engine.CurrentAgentBuild().Build, IncludeCurrent: include})
			op := &domain.Operation{ID: "agents", Kind: domain.OperationUpgradeAgents, Payload: payload}
			done := false
			for range 100 {
				p = New(p.options)
				r, e := p.RunOperation(t.Context(), rc, op)
				if e != nil {
					t.Fatal(e)
				}
				if r.Checkpoint != nil {
					op.Checkpoint = r.Checkpoint
				}
				if r.Done {
					done = true
					break
				}
			}
			if !done {
				t.Fatal("rollout did not finish")
			}
			optional := false
			seen := map[string]int{}
			for _, name := range wrapped.names {
				seen[name]++
				if components[name] {
					optional = true
				} else if optional {
					t.Fatal("database rolled after optional component", wrapped.names)
				}
			}
			for name := range b.deployed {
				want := 1
				if name == s.Members["auth"].Name && !include {
					want = 0
				}
				if seen[name] != want {
					t.Fatalf("%s deployments %d, want %d: %v", name, seen[name], want, wrapped.names)
				}
			}
			after, _ := loadState(rc.Cluster)
			versions := map[string]string{}
			for _, m := range after.Members {
				versions[m.Name] = m.Version
			}
			if !reflect.DeepEqual(before, versions) {
				t.Fatal("component version changed during agent rollout")
			}
		})
	}
}
func TestComponentMaintenanceStartOnlyAndHealing(t *testing.T) {
	for _, change := range []string{"config", "resources", "remove"} {
		t.Run(change, func(t *testing.T) {
			p, rc, b := setupProvider(t)
			convergeProvider(t, p, rc)
			s, _ := loadState(rc.Cluster)
			originalOptions := append(json.RawMessage(nil), rc.Cluster.Spec.EngineOptions...)
			// Keep freshly issued PKI valid while freezing a closed window.
			at := time.Now().UTC()
			rc.Clock = importReplayClock{at: at}
			rc.Cluster.Spec.Maintenance = &domain.MaintenancePolicy{Windows: []domain.MaintenanceWindow{{Schedule: "0 " + at.Add(2*time.Hour).Format("15") + " * * *", Duration: "1h"}}}
			switch change {
			case "config":
				rc.Cluster.Spec.EngineOptions = json.RawMessage(`{"siteUrl":"https://app.example.com"}`)
			case "resources":
				c := rc.Cluster.Spec.Components.Extra["auth"]
				c.Resources.MaxCPU++
				rc.Cluster.Spec.Components.Extra["auth"] = c
			case "remove":
				c := rc.Cluster.Spec.Components.Extra["auth"]
				c.Replicas = 0
				rc.Cluster.Spec.Components.Extra["auth"] = c
			}
			handled, e := p.syncComponents(t.Context(), rc)
			if e != nil || !handled {
				t.Fatal(handled, e)
			}
			after, _ := loadState(rc.Cluster)
			for component, before := range s.Members {
				current := after.Members[component]
				if current == nil || current.Stage != before.Stage || current.ServiceID != before.ServiceID ||
					current.Version != before.Version || current.ConfigVersion != before.ConfigVersion ||
					current.ConfigHash != before.ConfigHash || current.Replicas != before.Replicas ||
					!reflect.DeepEqual(current.Resources, before.Resources) {
					t.Fatalf("closed window disrupted component %s", component)
				}
			}
			// A deployment already beyond its boundary must finish even while closed.
			after.Members["auth"].Stage = engine.ComponentDeployed
			if e := saveState(rc.Cluster, after); e != nil {
				t.Fatal(e)
			}
			// Remove new desired intent: only in-flight readiness is under test.
			rc.Cluster.Spec.EngineOptions = originalOptions
			c := rc.Cluster.Spec.Components.Extra["auth"]
			c.Replicas = 1
			c.Resources = after.Members["auth"].Resources
			rc.Cluster.Spec.Components.Extra["auth"] = c
			for range 5 {
				if _, e := p.syncComponents(t.Context(), rc); e != nil {
					t.Fatal(e)
				}
			}
			after, _ = loadState(rc.Cluster)
			if after.Members["auth"].Stage != engine.ComponentJoined {
				t.Fatal("window blocked readiness")
			}
			delete(b.services, after.Members["auth"].Name)
			b.deployed[after.Members["auth"].Name] = false
			for range 15 {
				if _, e := p.syncComponents(t.Context(), rc); e != nil {
					t.Fatal(e)
				}
			}
			if !b.deployed[after.Members["auth"].Name] {
				t.Fatal("component healing waited for window")
			}
		})
	}
}
func TestSupabaseAgentCancellationBetweenMembers(t *testing.T) {
	p, rc, b := setupProvider(t)
	convergeProvider(t, p, rc)
	b.agentBuilds = map[string]string{}
	for name := range b.deployed {
		b.agentBuilds[name] = engine.CurrentAgentBuild().Build
	}
	s, _ := loadState(rc.Cluster)
	for _, m := range s.Members {
		b.agentBuilds[m.Name] = "old"
	}
	cp := agentUpgradeCheckpoint{Target: engine.AgentUpgradePayload{TargetBuild: engine.CurrentAgentBuild().Build}, CoreDone: true, Order: []string{"gateway", "auth", "rest"}}
	raw, _ := json.Marshal(cp)
	op := &domain.Operation{Kind: domain.OperationUpgradeAgents, Checkpoint: raw}
	r, e := p.CancelOperation(t.Context(), rc, op)
	if e != nil || !r.Done {
		t.Fatal("cancellation did not stop between components", r, e)
	}
}

func TestOptionalAgentRolloutWindowClosesBetweenMembers(t *testing.T) {
	p, rc, b := setupProvider(t)
	convergeProvider(t, p, rc)
	s, err := loadState(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	b.agentBuilds = map[string]string{}
	for _, m := range s.Members {
		b.agentBuilds[m.Name] = "old"
	}
	wrapped := &agentRolloutBackend{testBackend: b}
	rc.Backend = wrapped
	cp := agentUpgradeCheckpoint{
		Target:   engine.AgentUpgradePayload{TargetBuild: engine.CurrentAgentBuild().Build},
		CoreDone: true,
		Order:    []string{"gateway", "auth"},
	}
	raw, err := json.Marshal(cp)
	if err != nil {
		t.Fatal(err)
	}
	op := &domain.Operation{Kind: domain.OperationUpgradeAgents, Checkpoint: raw}
	step := func() engine.OpResult {
		t.Helper()
		p = New(p.options)
		r, err := p.RunOperation(t.Context(), rc, op)
		if err != nil {
			t.Fatal(err)
		}
		if r.Checkpoint != nil {
			op.Checkpoint = r.Checkpoint
		}
		return r
	}
	step()
	if len(wrapped.names) != 0 || json.Unmarshal(op.Checkpoint, &cp) != nil || !cp.Preparing {
		t.Fatal("optional deployment did not persist preparation intent first")
	}
	step()
	first := s.Members["gateway"].Name
	if !reflect.DeepEqual(wrapped.names, []string{first}) {
		t.Fatal("first optional member did not deploy", wrapped.names)
	}
	at := time.Now().UTC()
	rc.Clock = importReplayClock{at: at}
	rc.Cluster.Spec.Maintenance = &domain.MaintenancePolicy{Windows: []domain.MaintenanceWindow{{Schedule: "0 " + at.Add(2*time.Hour).Format("15") + " * * *", Duration: "1h"}}}
	b.agentBuilds[first] = "old"
	for range 3 {
		step()
	}
	if err := json.Unmarshal(op.Checkpoint, &cp); err != nil {
		t.Fatal(err)
	}
	if !cp.Waiting || cp.Index != 0 {
		t.Fatal("closed window bypassed recovering member build fence", cp)
	}
	b.agentBuilds[first] = engine.CurrentAgentBuild().Build
	for range 5 {
		step()
		if err := json.Unmarshal(op.Checkpoint, &cp); err != nil {
			t.Fatal(err)
		}
		if cp.Index == 1 {
			break
		}
	}
	if cp.Waiting || cp.Index != 1 {
		t.Fatal("closed window stranded recovering optional member", cp)
	}
	r := step()
	if len(wrapped.names) != 1 || r.Message != "Waiting for maintenance window" || r.RequeueAfter <= 0 {
		t.Fatal("next optional member redeployed outside window", wrapped.names, r)
	}
	after, err := loadState(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	if after.Pending != nil || after.Members["auth"].ConfigVersion != s.Members["auth"].ConfigVersion {
		t.Fatal("waiting changed next optional member configuration or deployment")
	}
	op.IgnoreMaintenanceWindow = true
	raw, err = json.Marshal(op)
	if err != nil {
		t.Fatal(err)
	}
	op = &domain.Operation{}
	if err := json.Unmarshal(raw, op); err != nil {
		t.Fatal(err)
	}
	step()
	step() // Submit the already-persisted preparation intent.
	if !reflect.DeepEqual(wrapped.names, []string{first, s.Members["auth"].Name}) {
		t.Fatal("persisted override did not permit optional deployment", wrapped.names)
	}
	for range 8 {
		r = step()
		if r.Done {
			break
		}
	}
	if !r.Done || rc.Operation != nil {
		t.Fatal("optional rollout failed to complete or leaked operation context", r)
	}
}

// The v0.5.1 agent upgrade is the rolling step that restarts pre-cluster
// Realtime members into the cluster: old agents never report membership and
// must not block the upgrade, while the upgraded member only completes once
// every instance reports the full cluster.
func TestRealtimeAgentUpgradeJoinsCluster(t *testing.T) {
	p, rc, b := setupProvider(t)
	component := rc.Cluster.Spec.Components.Extra["realtime"]
	component.Replicas = 2
	rc.Cluster.Spec.Components.Extra["realtime"] = component
	convergeProvider(t, p, rc)
	s, err := loadState(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	name := s.Members["realtime"].Name
	// Simulate the member as the pre-cluster release (v0.5.0) published it,
	// including that release's Realtime artifact.
	legacyMember := s.Members["realtime"]
	legacyMember.RealtimeClustered = false
	legacyMember.Version = "2.153.3"
	current, err := nativeartifacts.Get(componentArtifact("realtime"))
	if err != nil {
		t.Fatal(err)
	}
	if current.Version == legacyMember.Version {
		t.Fatal("fixture must model a Realtime artifact update")
	}
	legacy, err := p.desiredSpec(t.Context(), rc, legacyMember)
	if err != nil {
		t.Fatal(err)
	}
	if legacy.RealtimeCluster != nil || legacy.Version != legacyMember.Version {
		t.Fatal("pre-cluster member rendered the cluster identity or a new artifact", legacy.Version)
	}
	if err := p.publishConfig(t.Context(), rc, legacyMember, legacy); err != nil {
		t.Fatal(err)
	}
	published := legacyMember.ConfigVersion
	if err := saveState(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	// A control-plane upgrade alone must not republish (restart) Realtime.
	rc.Cluster.Generation++
	p = New(p.options)
	convergeProvider(t, p, rc)
	if s, err = loadState(rc.Cluster); err != nil {
		t.Fatal(err)
	}
	if m := s.Members["realtime"]; m.ConfigVersion != published || m.RealtimeClustered || m.Version != legacy.Version || m.ConfigHash != legacy.RestartToken {
		t.Fatalf("control-plane reconcile republished pre-cluster Realtime: version %d -> %d, clustered=%v, artifact %s", published, m.ConfigVersion, m.RealtimeClustered, m.Version)
	}
	b.agentBuilds = map[string]string{}
	for _, m := range s.Members {
		b.agentBuilds[m.Name] = engine.CurrentAgentBuild().Build
	}
	b.agentBuilds[name] = "old"
	b.realtimeNodes = map[string]int{name: 0}
	wrapped := &agentRolloutBackend{testBackend: b}
	rc.Backend = wrapped
	cp := agentUpgradeCheckpoint{Target: engine.AgentUpgradePayload{TargetBuild: engine.CurrentAgentBuild().Build}, CoreDone: true, Order: []string{"realtime"}}
	raw, err := json.Marshal(cp)
	if err != nil {
		t.Fatal(err)
	}
	op := &domain.Operation{Kind: domain.OperationUpgradeAgents, Checkpoint: raw}
	step := func() engine.OpResult {
		t.Helper()
		p = New(p.options)
		r, err := p.RunOperation(t.Context(), rc, op)
		if err != nil {
			t.Fatal("pre-cluster Realtime blocked its agent upgrade:", err)
		}
		if r.Checkpoint != nil {
			op.Checkpoint = r.Checkpoint
		}
		if err := json.Unmarshal(op.Checkpoint, &cp); err != nil {
			t.Fatal(err)
		}
		return r
	}
	for range 3 {
		if step(); len(wrapped.names) != 0 {
			break
		}
	}
	if !reflect.DeepEqual(wrapped.names, []string{name}) || !cp.Waiting {
		t.Fatal("old-build Realtime member was not upgraded", wrapped.names, cp)
	}
	for _, nodes := range []int{0, 1} {
		b.realtimeNodes[name] = nodes
		for range 3 {
			if r := step(); r.Done || cp.Index != 0 || !cp.Waiting {
				t.Fatalf("upgrade completed while Realtime reports %d of 2 cluster nodes: %+v", nodes, cp)
			}
		}
	}
	b.realtimeNodes[name] = 2
	done := false
	for range 5 {
		if step().Done {
			done = true
			break
		}
	}
	if !done || cp.Index != 1 || len(wrapped.names) != 1 {
		t.Fatal("upgraded Realtime cluster did not complete the rollout", cp, wrapped.names)
	}
	if s, err = loadState(rc.Cluster); err != nil {
		t.Fatal(err)
	}
	if m := s.Members["realtime"]; !m.RealtimeClustered || m.ConfigVersion != published+1 || m.Version != current.Version {
		t.Fatalf("agent rollout did not switch Realtime to the cluster and artifact %s with one configuration: clustered=%v artifact %s, version %d -> %d", current.Version, m.RealtimeClustered, m.Version, published, m.ConfigVersion)
	}
	raw, err = rc.Secrets.GetClusterSecret(t.Context(), rc.Cluster.Ref(), "supabase/config/"+name)
	if err != nil {
		t.Fatal(err)
	}
	var config agentapi.MemberConfig
	var spec sbspec.Spec
	if err := json.Unmarshal(raw, &config); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(config.EngineSpec, &spec); err != nil || spec.RealtimeCluster == nil || spec.Version != current.Version {
		t.Fatal("published Realtime configuration lacks the cluster identity or current artifact after the agent rollout", err, spec.Version)
	}
}

func TestDisabledComponentMaintenanceThroughSync(t *testing.T) {
	for _, component := range []string{"auth", "gateway"} {
		t.Run(component, func(t *testing.T) {
			p, rc, backend := setupProvider(t)
			public := &publicBackend{testBackend: backend}
			rc.Backend = public
			rc.Cluster.Spec.EngineOptions = json.RawMessage(`{"gateway":{"publicHttps":true}}`)
			convergeProvider(t, p, rc)
			state, err := loadState(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			member := state.Members[component]
			at := time.Now().UTC()
			rc.Clock = importReplayClock{at: at}
			window := &domain.MaintenancePolicy{Windows: []domain.MaintenanceWindow{{Schedule: "0 " + at.Add(2*time.Hour).Format("15") + " * * *", Duration: "1h"}}}
			rc.Cluster.Spec.Maintenance = window
			desired := rc.Cluster.Spec.Components.Extra[component]
			desired.Replicas = 0
			rc.Cluster.Spec.Components.Extra[component] = desired
			for range 3 {
				if _, err := p.Sync(t.Context(), rc); err != nil {
					t.Fatal(err)
				}
				state, err = loadState(rc.Cluster)
				if err != nil {
					t.Fatal(err)
				}
				if state.Members[component] == nil || backend.services[member.Name] == nil || state.Pending != nil {
					t.Fatalf("closed window started component removal: %+v", state)
				}
			}
			if !public.enabled {
				t.Fatal("closed window changed gateway exposure")
			}
			rc.Cluster.Spec.Maintenance = nil
			for range 3 {
				if _, err := p.Sync(t.Context(), rc); err != nil {
					t.Fatal(err)
				}
				state, err = loadState(rc.Cluster)
				if err != nil {
					t.Fatal(err)
				}
				if state.Pending != nil && state.Pending.Action == "delete" {
					break
				}
			}
			state, err = loadState(rc.Cluster)
			if err != nil || state.Pending == nil || state.Pending.Action != "delete" {
				t.Fatalf("open window did not submit deletion: %+v %v", state, err)
			}
			rc.Cluster.Spec.Maintenance = window
			if _, err := p.Sync(t.Context(), rc); err != nil {
				t.Fatal(err)
			}
			state, err = loadState(rc.Cluster)
			if err != nil || state.Members[component] != nil || state.Pending != nil || backend.services[member.Name] != nil {
				t.Fatalf("closed window blocked accepted deletion completion: %+v %v", state, err)
			}
		})
	}
}

type pausedCoreRolloutBackend struct{ *testBackend }

func (b *pausedCoreRolloutBackend) OpStatus(ctx context.Context, op infra.Op) (infra.OpState, error) {
	if op.ID == "paused-proxy" {
		return infra.OpState{Failed: true, Message: "ProxySQL rollout paused; incumbents were retained"}, nil
	}
	return b.testBackend.OpStatus(ctx, op)
}

func TestAgentRolloutCorePausedProxyFailsPermanently(t *testing.T) {
	p, rc, b := setupProvider(t)
	convergeProvider(t, p, rc)
	rc.Backend = &pausedCoreRolloutBackend{testBackend: b}
	core, _ := json.Marshal(map[string]any{
		"target": engine.AgentUpgradePayload{TargetBuild: engine.CurrentAgentBuild().Build, IncludeCurrent: true},
		"order":  []string{"demopx"}, "waiting": true, "deploy": infra.Op{ID: "paused-proxy"},
	})
	raw, _ := json.Marshal(agentUpgradeCheckpoint{Core: core})
	op := &domain.Operation{Kind: domain.OperationUpgradeAgents, Checkpoint: raw}
	for _, cancel := range []bool{false, true} {
		var err error
		if cancel {
			_, err = p.CancelOperation(t.Context(), rc, op)
		} else {
			_, err = p.RunOperation(t.Context(), rc, op)
		}
		if !errors.Is(err, engine.ErrInvalid) || !strings.Contains(err.Error(), "incumbents were retained") || !strings.Contains(err.Error(), "manual recovery") {
			t.Fatalf("core failure became retryable: %v", err)
		}
	}
}

type ambiguousCoreRolloutBackend struct {
	*testBackend
	deploys, lookups, polls int
	requestID               string
	state                   infra.OpState
}

func (b *ambiguousCoreRolloutBackend) Capabilities() infra.Capabilities {
	c := b.testBackend.Capabilities()
	c.ProxyDeploymentPreservesServing = true
	return c
}

func (*ambiguousCoreRolloutBackend) ProxyUpdatesPreserveServing(context.Context, string) (bool, error) {
	return true, nil
}

func (b *ambiguousCoreRolloutBackend) Deploy(_ context.Context, _ string, d infra.Deployment) (infra.Op, error) {
	b.deploys++
	b.requestID = d.RequestID
	return infra.Op{}, errors.New("reply lost")
}

func (b *ambiguousCoreRolloutBackend) LookupProxyDeployment(_ context.Context, name, requestID string) (*infra.Op, error) {
	b.lookups++
	if b.deploys == 0 {
		return nil, nil
	}
	if name != "demopx" || requestID == "" || requestID != b.requestID {
		return nil, errors.New("request identity mismatch")
	}
	return &infra.Op{ID: "accepted-proxy"}, nil
}

func (b *ambiguousCoreRolloutBackend) OpStatus(_ context.Context, op infra.Op) (infra.OpState, error) {
	b.polls++
	if op.ID != "accepted-proxy" {
		return infra.OpState{}, errors.New("wrong deployment")
	}
	return b.state, nil
}

func TestAgentRolloutCoreAmbiguousProxyCancellation(t *testing.T) {
	for _, terminal := range []string{"completed", "paused", "rolled-back"} {
		t.Run(terminal, func(t *testing.T) {
			p, rc, b := setupProvider(t)
			convergeProvider(t, p, rc)
			b.agentBuilds = map[string]string{}
			for name := range b.deployed {
				b.agentBuilds[name] = engine.CurrentAgentBuild().Build
			}
			core, _ := json.Marshal(map[string]any{
				"target": engine.AgentUpgradePayload{TargetBuild: engine.CurrentAgentBuild().Build, IncludeCurrent: true},
				"order":  []string{"demopx", "demop1"},
			})
			raw, _ := json.Marshal(agentUpgradeCheckpoint{Core: core})
			op := &domain.Operation{ID: "agents", Kind: domain.OperationUpgradeAgents, Checkpoint: raw}
			backend := &ambiguousCoreRolloutBackend{testBackend: b}
			rc.Backend = backend
			result, err := p.RunOperation(t.Context(), rc, op)
			if err != nil || result.Done || backend.deploys != 0 {
				t.Fatalf("core did not checkpoint intent before upload: %+v %v", result, err)
			}
			op.Checkpoint = result.Checkpoint
			if _, err := p.RunOperation(t.Context(), rc, op); err == nil || !strings.Contains(err.Error(), "reply lost") || backend.deploys != 1 || backend.requestID != op.ID {
				t.Fatalf("did not lose accepted core reply: deploys=%d request=%q err=%v", backend.deploys, backend.requestID, err)
			}
			p = New(p.options)
			result, err = p.CancelOperation(t.Context(), rc, op)
			if err != nil || result.Done || backend.polls != 1 {
				t.Fatalf("wrapper abandoned accepted platform work: %+v %v", result, err)
			}
			op.Checkpoint = result.Checkpoint
			backend.state = infra.OpState{Done: terminal == "completed", Failed: terminal != "completed", Status: terminal, Message: terminal}
			result, err = p.CancelOperation(t.Context(), rc, op)
			if terminal == "completed" {
				if err != nil || result.Done {
					t.Fatalf("wrapper lost core member settlement: %+v %v", result, err)
				}
				op.Checkpoint = result.Checkpoint
				result, err = p.CancelOperation(t.Context(), rc, op)
				if err != nil || !result.Done {
					t.Fatalf("wrapper did not finish cancellation after settlement: %+v %v", result, err)
				}
			} else if err == nil || !result.Done || !strings.Contains(err.Error(), "manual recovery") {
				t.Fatalf("wrapper discarded terminal core cancellation failure: %+v %v", result, err)
			}
			if backend.deploys != 1 || backend.polls != 2 {
				t.Fatalf("wrapper replayed or lost the core receipt: deploys=%d polls=%d", backend.deploys, backend.polls)
			}
		})
	}
}
