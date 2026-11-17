// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/infra"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

type absentRuntimeBackend struct {
	*fakeBackend
	member  string
	failure error
}

func (b absentRuntimeBackend) Containers(ctx context.Context, name string) ([]infra.Container, error) {
	if name == b.member {
		return nil, b.failure
	}
	return b.fakeBackend.Containers(ctx, name)
}

func TestStatusAbsentMemberRuntime(t *testing.T) {
	for _, provider := range []string{"mysql", "pxc"} {
		for _, kind := range []string{"absent", "transient", "inventory-race"} {
			t.Run(provider+"/"+kind, func(t *testing.T) {
				var p *Core
				var rc *engine.Context
				var b *fakeBackend
				if provider == "pxc" {
					p, rc, b = setupPXC(t)
				} else {
					p, rc, b = setup(t, "group")
				}
				converge(t, p, rc, b)
				s, err := load(rc.Cluster)
				if err != nil {
					t.Fatal(err)
				}
				name := s.data()[0].Name
				failure := error(infra.ErrNotFound)
				if kind == "transient" {
					failure = errors.New("platform temporarily unavailable")
				}
				if kind != "inventory-race" {
					delete(b.services, name)
				}
				rc.Backend = absentRuntimeBackend{b, name, failure}
				status, err := p.Status(t.Context(), rc)
				if kind != "absent" {
					if !errors.Is(err, failure) {
						t.Fatalf("platform error lost: %v", err)
					}
					return
				}
				if err != nil {
					t.Fatalf("absent runtime blocked status: %v", err)
				}
				if status.Phase == domain.PhaseReady {
					t.Fatal("absent runtime reported Ready")
				}
				found := false
				for _, c := range status.Conditions {
					if c.Type == "MemberRuntimeAbsent" && c.Key == name && strings.Contains(c.Message, name) {
						found = true
					}
				}
				if !found {
					t.Fatalf("missing member condition: %+v", status.Conditions)
				}
				for _, m := range status.Members {
					if m.Name == name && (m.Health || m.Agent.Healthy) {
						t.Fatalf("absent runtime contributed healthy evidence: %+v", m)
					}
				}
				op := &domain.Operation{ID: "replace-absent", Namespace: rc.Cluster.Namespace, Cluster: rc.Cluster.Name, Kind: domain.OperationReplaceMember, Payload: json.RawMessage(`{"member":"` + name + `"}`)}
				st := rc.Store.(*store.Store)
				if err := st.EnqueueOperation(t.Context(), op); err != nil {
					t.Fatal(err)
				}
				if ok, err := p.CanClaimOperation(rc.Cluster); err != nil || !ok {
					t.Fatalf("replacement admission blocked: %v %v", ok, err)
				}
				claimed, err := st.ClaimOperation(t.Context(), rc.Cluster.Ref())
				if err != nil || claimed == nil || claimed.ID != op.ID || claimed.Phase != domain.PhaseRunning {
					t.Fatalf("replacement not claimable: %+v %v", claimed, err)
				}
				result, err := p.RunOperation(t.Context(), rc, claimed)
				if err != nil || result.Step != "join" {
					t.Fatalf("claimed replacement did not start joining: %+v %v", result, err)
				}
			})
		}
	}
}
