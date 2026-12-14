// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package reconciler

import (
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	"github.com/KarakoramDev/Karakoram/internal/infra/fake"
	"github.com/KarakoramDev/Karakoram/internal/secrets"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

// A Ready cluster whose full-outage re-formation has started bootstrapping a
// new epoch is degraded, not being created again. Availability publication
// must report Ready → Degraded rather than silently storing Creating, which
// later surfaced as a misleading Creating → Degraded event.
func TestMySQLFullOutageReformationReportsReadyToDegraded(t *testing.T) {
	const group = "11111111-2222-3333-4444-555555555555"
	p := mysql.New(mysql.Options{})
	m, st := newTestManager(t, p)
	backend := mysqlBudgetBackend{Backend: fake.New(fake.Options{})}
	m.opts.Namespaces = engine.StaticNamespaces{DefaultBackend: backend}
	c := &domain.Cluster{Name: "reformgr", Generation: 1, Spec: domain.ClusterSpec{Provider: "mysql", Topology: domain.Topology{Type: "group"}}}
	p.ApplyDefaults(&c.Spec)
	c.Spec.Backup.PITR.Enabled = false
	c.Status = domain.ClusterStatus{Phase: domain.PhaseReady, ObservedGeneration: 1}
	var members []map[string]any
	for i := range 4 {
		name, role, component := fmt.Sprintf("%sm%d", c.Name, i), "data", c.Spec.Components.Engine
		if i == 3 {
			name, role, component = c.Name+"mx", "proxy", c.Spec.Components.Extra["proxy"]
		}
		members = append(members, map[string]any{
			"name": name, "role": role, "index": i, "serviceId": name + "-id", "stage": "joined",
			"version": c.Spec.Version, "resources": component.Resources, "replicas": 1,
			"configVersion": 1, "initialized": role == "data", "serverUUID": mysqlBudgetNativeUUID(name),
		})
		if role == "data" {
			members[len(members)-1]["volume"] = name + "v"
			members[len(members)-1]["volumeId"] = name + "v-id"
		}
	}
	internal := map[string]any{"mysql": map[string]any{
		"uid": "reformation-phase-fixture", "nextIndex": 3, "configVersion": 1, "topology": "group", "members": members,
		"formation": map[string]any{"groupName": group, "formationEpoch": 1, "seed": c.Name + "m0", "state": "formed"},
	}}
	var err error
	if c.Internal, err = json.Marshal(internal); err != nil {
		t.Fatal(err)
	}
	if err = st.CreateCluster(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	for _, member := range members {
		name := member["name"].(string)
		if err := st.SetAgentToken(t.Context(), &domain.AgentToken{Namespace: c.Ref().Namespace, Cluster: c.Name, Member: name, Token: name, Hash: secrets.Hash(name)}); err != nil {
			t.Fatal(err)
		}
	}
	var outage atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		switch r.URL.Path {
		case "/v1/status":
			json.NewEncoder(w).Encode(agentapi.Status{ConfigVersion: 100000})
		case "/v1/mysql/status":
			status := myspec.StatusResponse{ServerUUID: mysqlBudgetNativeUUID(name), MemberState: "ONLINE", MemberRole: "PRIMARY", GroupMembers: 3, DataIdentity: myspec.DataIdentity{Initialized: true, FormationEpoch: 1}}
			if outage.Load() {
				status.MemberState, status.MemberRole, status.GroupMembers = "OFFLINE", "", 0
			}
			json.NewEncoder(w).Encode(status)
		case "/v1/mysql/proxy-status":
			json.NewEncoder(w).Encode(myspec.ProxyStatusResponse{})
		default:
			t.Errorf("unexpected native action %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	m.opts.Context.Agents = mysqlBudgetAgents{url: server.URL, ca: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})}
	rc := m.opts.Context
	rc.Cluster, rc.Backend, rc.Namespace = c, backend, c.Ref().Namespace
	if _, err = p.Sync(t.Context(), &rc); err != nil {
		t.Fatal(err)
	}
	// Re-formation selected m0 as the seed of a new epoch; the other members
	// wait offline to rejoin it.
	if err = json.Unmarshal(c.Internal, &internal); err != nil {
		t.Fatal(err)
	}
	owned := internal["mysql"].(map[string]any)
	formation := owned["formation"].(map[string]any)
	formation["state"], formation["formationEpoch"] = "bootstrapping", 2
	formation["reformation"] = map[string]any{"state": "bootstrapping"}
	for _, value := range owned["members"].([]any) {
		member := value.(map[string]any)
		if member["role"] == "data" && member["name"] != c.Name+"m0" {
			member["offline"], member["stage"] = true, "deployed"
		}
	}
	if c.Internal, err = json.Marshal(internal); err != nil {
		t.Fatal(err)
	}
	c.Status.Phase = domain.PhaseReady
	if err = st.UpdateClusterState(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	outage.Store(true)
	if err = m.observeDuringBackoff(t.Context(), c.Ref()); err != nil {
		t.Fatal(err)
	}
	stored, err := st.GetCluster(t.Context(), c.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != domain.PhaseDegraded {
		t.Fatalf("re-forming cluster published phase %s, want %s", stored.Status.Phase, domain.PhaseDegraded)
	}
	events, err := st.ListEvents(t.Context(), store.EventFilter{})
	if err != nil {
		t.Fatal(err)
	}
	var degraded []string
	for _, event := range events {
		if event.Cluster == c.Name && event.Reason == "ClusterDegraded" {
			degraded = append(degraded, event.Message)
		}
	}
	if len(degraded) != 1 || !strings.HasPrefix(degraded[0], "Ready → Degraded") {
		t.Fatalf("ClusterDegraded events = %q, want one starting with %q", degraded, "Ready → Degraded")
	}
}
