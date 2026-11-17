// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/infra"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

type absentRuntimeBackend struct {
	*fakeBackend
	member  string
	failure error
	runtime *infra.Service
}

func (b absentRuntimeBackend) Containers(ctx context.Context, name string) ([]infra.Container, error) {
	if name == b.member {
		return nil, b.failure
	}
	return b.fakeBackend.Containers(ctx, name)
}

func (b absentRuntimeBackend) GetService(ctx context.Context, name string) (*infra.Service, error) {
	if name == b.member && b.runtime != nil {
		return nil, nil
	}
	return b.fakeBackend.GetService(ctx, name)
}

func (b absentRuntimeBackend) GetServiceByID(ctx context.Context, name, id string) (*infra.Service, error) {
	if name == b.member && b.runtime != nil {
		return b.runtime, nil
	}
	return b.fakeBackend.GetService(ctx, name)
}

func TestStatusAbsentMemberRuntime(t *testing.T) {
	for _, role := range []string{"data", "proxy"} {
		for _, kind := range []string{"absent", "transient", "inventory-race", "inventory-omission"} {
			t.Run(role+"/"+kind, func(t *testing.T) {
				p, rc, b := setup(t, "ha")
				s := converge(t, p, rc)
				name := ""
				for _, m := range s.Members {
					if m.Role == role {
						name = m.Name
						break
					}
				}
				if name == "" {
					t.Fatal("member fixture missing")
				}
				failure := error(infra.ErrNotFound)
				if kind == "transient" {
					failure = errors.New("platform temporarily unavailable")
				}
				var runtime *infra.Service
				if kind == "inventory-omission" {
					runtime = b.services[name]
				}
				if kind != "inventory-race" {
					delete(b.services, name)
				}
				rc.Backend = absentRuntimeBackend{fakeBackend: b, member: name, failure: failure, runtime: runtime}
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
				if role == "proxy" {
					return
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

func TestRetirementInventoryOmissionCannotFenceLiveIdentity(t *testing.T) {
	for _, checkpoint := range []string{"runtime-stop", "runtime-stopped", "removed-etcd"} {
		t.Run(checkpoint, func(t *testing.T) {
			p, rc, b := setup(t, "ha")
			s := converge(t, p, rc)
			m := s.find("demop1")
			runtime := b.services[m.Name]
			rc.Backend = absentRuntimeBackend{fakeBackend: b, member: m.Name, failure: infra.ErrNotFound, runtime: runtime}
			m.Removing, m.Retirement = true, checkpoint
			if checkpoint != "runtime-stop" {
				m.RetirementOp = &infra.Op{}
			}
			if checkpoint == "runtime-stop" {
				// Publish the real proxy-drain revision before testing the
				// subsequent absent-runtime fencing decision.
				if ok, err := fenceRetirement(t.Context(), rc, s, m); err != nil || ok {
					t.Fatalf("proxy drain setup: %v %v", ok, err)
				}
			}
			before := len(b.actions)
			ok, err := fenceRetirement(t.Context(), rc, s, m)
			if ok || err == nil {
				t.Fatalf("live identity accepted as stopped: %v %v", ok, err)
			}
			if m.Retirement != checkpoint || checkpoint == "runtime-stop" && m.RetirementOp != nil {
				t.Fatal("synthesized absent runtime stop receipt")
			}
			for _, action := range b.actions[before:] {
				if strings.HasPrefix(action, "remove:") || strings.HasPrefix(action, "delete:") {
					t.Fatalf("unfenced predecessor retired: %s", action)
				}
			}
			if s.find(m.Name) == nil {
				t.Fatal("forgot live predecessor")
			}
		})
	}
}

func TestReplacementInventoryOmissionCannotRetirePredecessor(t *testing.T) {
	for _, stage := range []string{"remove-etcd", "promote", "retire"} {
		t.Run(stage, func(t *testing.T) {
			p, rc, b := setup(t, "ha")
			s := converge(t, p, rc)
			old := s.find("demop1")
			rc.Backend = absentRuntimeBackend{fakeBackend: b, member: old.Name, failure: infra.ErrNotFound, runtime: b.services[old.Name]}
			old.Retirement, old.RetirementOp = "runtime-stopped", &infra.Op{}
			s.Replacement = &replacementState{Operation: "replace", Old: old.Name, New: "demop2", Stage: stage}
			before := len(b.actions)
			if _, err := p.advanceReplacement(t.Context(), rc, s); err == nil {
				t.Fatal("replacement accepted an unfenced live recorded identity")
			}
			if len(b.actions) != before || s.find(old.Name) == nil || s.Replacement.Stage != stage {
				t.Fatal("replacement mutated membership or retired an unfenced predecessor")
			}
		})
	}
}
