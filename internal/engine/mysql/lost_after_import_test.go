// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/infra"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

type lostAfterImportBackend struct {
	physicallyLostBackend
	deleteName            string
	holdDelete            bool
	retainedDeployReceipt bool
	terminalFailedDeploy  bool
	failDelete            bool
	deleteCalls           int
	ambiguousDelete       bool
}

func (b *lostAfterImportBackend) OpStatus(ctx context.Context, op infra.Op) (infra.OpState, error) {
	if op.ID == "lost-runtime-delete" {
		return infra.OpState{Done: !b.holdDelete && !b.failDelete, Failed: b.failDelete}, nil
	}
	if op.ID == "pre-loss-deploy" {
		return infra.OpState{Failed: b.terminalFailedDeploy}, nil
	}
	return b.fakeBackend.OpStatus(ctx, op)
}

func (b *lostAfterImportBackend) Stop(ctx context.Context, name string) (infra.Op, error) {
	if name == b.deleteName && b.retainedDeployReceipt {
		return infra.Op{}, fmt.Errorf("stop refused while deployment receipt is retained: %w", infra.ErrConflict)
	}
	return b.fakeBackend.Stop(ctx, name)
}

func (b *lostAfterImportBackend) DeleteServiceByID(ctx context.Context, name, id string) (infra.Op, error) {
	if name == b.deleteName {
		b.deleteCalls++
		if b.failDelete {
			return infra.Op{ID: "lost-runtime-delete"}, nil
		}
	}
	op, err := b.fakeBackend.DeleteServiceByID(ctx, name, id)
	if name == b.deleteName {
		op.ID = "lost-runtime-delete"
		if b.ambiguousDelete {
			return infra.Op{}, context.DeadlineExceeded
		}
	}
	return op, err
}

func TestLostAfterImportReplacement(t *testing.T) {
	for _, provider := range []string{"mysql", "pxc"} {
		for _, automatic := range []bool{false, true} {
			for _, checkpoint := range []string{"imported", "deploying", "deploying-terminal-failed", "deployed"} {
				t.Run(fmt.Sprintf("%s/automatic=%t/%s", provider, automatic, checkpoint), func(t *testing.T) {
					stage := checkpoint
					if stage == "deploying-terminal-failed" {
						stage = "deploying"
					}
					var p *Core
					var rc *engine.Context
					var b *fakeBackend
					if provider == "pxc" {
						p, rc, b = setupPXC(t)
						st := rc.Store.(*store.Store)
						if err := st.UpdateClusterSpec(t.Context(), rc.Cluster.Ref(), rc.Cluster.Spec); err != nil {
							t.Fatal(err)
						}
						cluster, err := st.GetCluster(t.Context(), rc.Cluster.Ref())
						if err != nil {
							t.Fatal(err)
						}
						rc.Cluster = cluster
					} else {
						p, rc, b = setup(t, "group")
					}
					p.options.AutoReplaceLostVolumes = automatic
					converge(t, p, rc, b)
					events := &gtidEvents{}
					rc.Events = events
					s, err := load(rc.Cluster)
					if err != nil {
						t.Fatal(err)
					}
					old := s.find(s.Formation.Seed)
					oldName, oldVolume, oldVolumeID := old.Name, old.Volume, old.VolumeID
					// Give the original incarnation a distinct ID: the fake importer normally
					// reuses hostname-id even after deletion.
					originalID := oldName + "-original-id"
					old.ServiceID, b.services[oldName].ID = originalID, originalID
					old.LastGTIDExecuted = b.native[oldName].GTIDExecuted
					for _, m := range s.data() {
						st := b.native[m.Name]
						st.GroupName = s.Formation.GroupName
						if provider == "mysql" {
							st.GTIDExecuted = recoverySID + ":1-20"
							old.LastGTIDExecuted = recoverySID + ":1-10"
						}
						st.MemberRole, st.ReadOnly, st.SuperReadOnly = "SECONDARY", true, true
						if m.Name != oldName && b.leader == oldName {
							st.MemberRole, st.ReadOnly, st.SuperReadOnly = "PRIMARY", false, false
							b.leader = m.Name
						}
						b.native[m.Name] = st
					}
					if err := save(rc.Cluster, s); err != nil {
						t.Fatal(err)
					}
					delete(b.services, oldName)
					delete(b.native, oldName)
					delete(b.deployed, oldName)
					previous := b.action
					b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
						if name == oldName {
							http.Error(w, "lost member is unreachable", http.StatusServiceUnavailable)
							return true
						}
						return previous != nil && previous(w, r, name)
					}
					imported := false
					for tick := range 20 {
						if _, err := p.Sync(t.Context(), rc); err != nil {
							t.Fatalf("runtime recovery tick %d: %v", tick, err)
						}
						s, err = load(rc.Cluster)
						if err != nil {
							t.Fatal(err)
						}
						old = s.find(oldName)
						if old.Stage == "imported" {
							imported = true
							break
						}
					}
					if !imported || old.ConfirmedVolumeLost || b.services[oldName] == nil || old.ServiceID == originalID || old.ServiceID != b.services[oldName].ID || b.services[oldVolume] == nil {
						t.Fatalf("runtime was not re-imported onto retained volume: member=%+v runtime=%+v", old, b.services[oldName])
					}
					recorded := false
					for _, event := range events.events {
						recorded = recorded || event.Reason == "RuntimeRecovery" && event.Resource == oldName
					}
					if !recorded {
						t.Fatal("runtime recovery event was not recorded")
					}
					if stage != "imported" {
						// Let Sync submit a real deployment, but do not make the old agent
						// reachable. Loss must fence both accepted and completed deployments.
						for tick := range 20 {
							if _, err := p.Sync(t.Context(), rc); err != nil {
								t.Fatalf("deploy tick %d: %v", tick, err)
							}
							s, err = load(rc.Cluster)
							if err != nil {
								t.Fatal(err)
							}
							old = s.find(oldName)
							if old.Stage == "deploying" {
								break
							}
						}
						if old.Stage != "deploying" || old.DeployOp == nil {
							t.Fatalf("deployment did not start: %+v", old)
						}
						if stage == "deployed" {
							receipt, err := b.OpStatus(t.Context(), *old.DeployOp)
							if err != nil || !receipt.Done || receipt.Failed {
								t.Fatalf("deployment receipt: %+v err=%v", receipt, err)
							}
							old.Stage, old.DeployOp = "deployed", nil
							if err := save(rc.Cluster, s); err != nil {
								t.Fatal(err)
							}
						}
						// Keep fake config application from resurrecting an unreachable process.
						delete(b.deployed, oldName)
					}
					if stage == "deploying" {
						old.DeployOp = &infra.Op{ID: "pre-loss-deploy"}
						if err := save(rc.Cluster, s); err != nil {
							t.Fatal(err)
						}
					}
					lossBackend := &lostAfterImportBackend{physicallyLostBackend: physicallyLostBackend{fakeBackend: b, volume: oldVolume, volumeID: oldVolumeID}, deleteName: oldName, holdDelete: true, retainedDeployReceipt: stage == "deploying", terminalFailedDeploy: checkpoint == "deploying-terminal-failed"}
					if stage == "deploying" {
						receipt, err := lossBackend.OpStatus(t.Context(), *old.DeployOp)
						if err != nil || receipt.Failed != lossBackend.terminalFailedDeploy {
							t.Fatalf("pre-loss deploy receipt: %+v err=%v", receipt, err)
						}
						if _, err := lossBackend.Stop(t.Context(), oldName); err == nil {
							t.Fatal("fixture did not retain deployment ownership against Stop")
						}
					}
					rc.Backend = lossBackend
					if _, err := p.Sync(t.Context(), rc); err != nil {
						t.Fatal(err)
					}
					s, err = load(rc.Cluster)
					if err != nil {
						t.Fatal(err)
					}
					old = s.find(oldName)
					if !old.ConfirmedVolumeLost || old.Stage != stage {
						t.Fatalf("loss did not retain %s checkpoint: %+v", stage, old)
					}
					cfg, err := p.MemberConfig(t.Context(), rc, oldName)
					if err != nil || len(cfg.DesiredProcesses) != 0 {
						t.Fatalf("confirmed-lost runtime was not process-fenced: desired=%v err=%v", cfg.DesiredProcesses, err)
					}
					for pass := range 2 {
						allowed, err := p.CanClaimOperation(rc.Cluster)
						reason, reasonErr := p.OperationClaimWaitReason(rc.Cluster)
						want := fmt.Sprintf("Waiting for lost member %s's re-imported runtime to be fenced", oldName)
						if err != nil || allowed || reasonErr != nil || reason != want {
							t.Fatalf("unfenced claim: allowed=%v reason=%q err=%v reasonErr=%v", allowed, reason, err, reasonErr)
						}
						p = restartLostAfterImportFixture(t, p, rc)
						if _, err := p.Sync(t.Context(), rc); err != nil {
							t.Fatal(err)
						}
						if len(b.deleted) != 1 || len(b.stopped) != 0 {
							t.Fatalf("restart resubmitted pending delete or stopped runtime (pass %d): deletes=%v stops=%v", pass, b.deleted, b.stopped)
						}
					}
					lossBackend.holdDelete = false
					if _, err := p.Sync(t.Context(), rc); err != nil {
						t.Fatal(err)
					}
					s, err = load(rc.Cluster)
					if err != nil {
						t.Fatal(err)
					}
					old = s.find(oldName)
					if old.LostRuntimeFence == nil || !old.LostRuntimeFence.Complete || old.ServiceID != "" || old.DeployOp != nil || b.services[oldName] != nil {
						t.Fatalf("runtime fence incomplete: member=%+v runtime=%+v", old, b.services[oldName])
					}
					allowed, err := p.CanClaimOperation(rc.Cluster)
					if err != nil || !allowed {
						t.Fatalf("replacement claim policy: allowed=%v err=%v", allowed, err)
					}
					reason, err := p.OperationClaimWaitReason(rc.Cluster)
					if err != nil || reason != "" {
						t.Fatalf("replacement claim wait reason: %q err=%v", reason, err)
					}
					st := rc.Store.(*store.Store)
					ops, err := st.ListOperations(t.Context(), rc.Cluster.Ref())
					if err != nil {
						t.Fatal(err)
					}
					if automatic {
						if len(ops) != 1 || ops[0].Kind != domain.OperationReplaceMember {
							t.Fatalf("automatic replacement not queued: %+v", ops)
						}
					} else {
						if len(ops) != 0 {
							t.Fatalf("automatic replacement queued while disabled: %+v", ops)
						}
						payload, _ := json.Marshal(map[string]string{"member": oldName})
						op := &domain.Operation{ID: "explicit-lost-after-import", Cluster: rc.Cluster.Name, Namespace: rc.Cluster.Namespace, Kind: domain.OperationReplaceMember, Phase: domain.PhasePending, Payload: payload}
						if err := st.EnqueueOperation(t.Context(), op); err != nil {
							t.Fatal(err)
						}
					}
					op, err := st.ClaimOperation(store.WithClusterSnapshot(t.Context(), rc.Cluster), rc.Cluster.Ref())
					if err != nil || op == nil || op.Phase != domain.PhaseRunning {
						t.Fatalf("replacement store claim: op=%+v err=%v", op, err)
					}
					rc.Operation = op
					finished, restarted := false, false
					for tick := range 240 {
						result, err := p.RunOperation(t.Context(), rc, op)
						if err != nil {
							t.Fatalf("operation tick %d: %v", tick, err)
						}
						op.Checkpoint = result.Checkpoint
						if result.Done {
							finished = true
							break
						}
						if _, err := p.Sync(t.Context(), rc); err != nil {
							t.Fatalf("replacement Sync tick %d: %v", tick, err)
						}
						b.apply(t, p, rc)
						s, err = load(rc.Cluster)
						if err != nil {
							t.Fatal(err)
						}
						if !restarted && s.Replacement != nil && s.Replacement.Stage == "retire" {
							p = restartLostAfterImportFixture(t, p, rc)
							restarted = true
						}
					}
					if !finished || !restarted {
						t.Fatalf("replacement incomplete: finished=%v restarted=%v state=%+v", finished, restarted, s.Replacement)
					}
					rc.Operation = nil
					if provider == "pxc" {
						day2Ticks(t, rc, b, func(current *state) bool { return !pxcFormationMappingPending(current) })
					}
					s, err = load(rc.Cluster)
					if err != nil {
						t.Fatal(err)
					}
					if s.find(oldName) != nil || b.services[oldName] != nil || b.services[oldVolume] != nil || len(s.data()) != 3 {
						t.Fatalf("re-imported predecessor was not retired: %+v", s)
					}
					if provider == "pxc" && (s.Formation.Seed == oldName || pxcFormationMappingPending(s)) {
						t.Fatal("PXC certification did not settle")
					}
				})
			}
		}
	}
}

func TestLostAfterImportClaimOperationOwnership(t *testing.T) {
	for _, tc := range []struct {
		name    string
		member  member
		allowed bool
	}{
		{"confirmed loss", member{Stage: "imported", ConfirmedVolumeLost: true, LostRuntimeFence: &lostRuntimeFence{ServiceID: "deleted-runtime", Complete: true}}, true},
		{"unfenced loss", member{Stage: "imported", ConfirmedVolumeLost: true}, false},
		{"ordinary joined loss", member{Stage: "joined", ConfirmedVolumeLost: true}, true},
		{"import batch", member{Stage: "imported", ConfirmedVolumeLost: true, LostRuntimeFence: &lostRuntimeFence{ServiceID: "deleted-runtime", Complete: true}, ImportBatch: &engine.ImportPlan{}}, false},
		{"proxy draining", member{Stage: "imported", ConfirmedVolumeLost: true, LostRuntimeFence: &lostRuntimeFence{ServiceID: "deleted-runtime", Complete: true}, ProxyDraining: true}, false},
		{"proxy drain operation", member{Stage: "imported", ConfirmedVolumeLost: true, LostRuntimeFence: &lostRuntimeFence{ServiceID: "deleted-runtime", Complete: true}, ProxyDrainOperation: "drain"}, false},
		{"not lost", member{Stage: "imported"}, false},
		{"identity conflict", member{Stage: "imported", RuntimeRecovery: engine.RuntimeRecovery{VolumeLost: true}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &state{Members: []*member{&tc.member}}
			s.Formation.State = "formed"
			c := new(domain.Cluster)
			if err := save(c, s); err != nil {
				t.Fatal(err)
			}
			p := New(Options{})
			allowed, err := p.CanClaimOperation(c)
			if err != nil || allowed != tc.allowed {
				t.Fatalf("claim allowed=%v want=%v err=%v", allowed, tc.allowed, err)
			}
			reason, err := p.OperationClaimWaitReason(c)
			if err != nil || (reason == "") != tc.allowed {
				t.Fatalf("claim reason=%q allowed=%v err=%v", reason, tc.allowed, err)
			}
		})
	}
}

func TestLostAfterImportSingleDeletion(t *testing.T) {
	p, rc, b := setup(t, "single")
	converge(t, p, rc, b)
	s, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	old := s.data()[0]
	name, volume, volumeID := old.Name, old.Volume, old.VolumeID
	delete(b.services, name)
	delete(b.native, name)
	delete(b.deployed, name)
	b.action = func(w http.ResponseWriter, r *http.Request, member string) bool {
		if member == name {
			http.Error(w, "runtime unreachable", http.StatusServiceUnavailable)
			return true
		}
		return false
	}
	for range 20 {
		if _, err := p.Sync(t.Context(), rc); err != nil {
			t.Fatal(err)
		}
		s, err = load(rc.Cluster)
		if err != nil {
			t.Fatal(err)
		}
		old = s.find(name)
		if old.Stage == "imported" {
			break
		}
	}
	if old.Stage != "imported" || old.ConfirmedVolumeLost {
		t.Fatalf("single runtime recovery did not import: %+v", old)
	}
	rc.Backend = physicallyLostBackend{fakeBackend: b, volume: volume, volumeID: volumeID}
	if _, err := p.Sync(t.Context(), rc); err != nil {
		t.Fatal(err)
	}
	p = restartLostAfterImportFixture(t, p, rc)
	if _, err := p.Sync(t.Context(), rc); err != nil {
		t.Fatal(err)
	}
	p = restartLostAfterImportFixture(t, p, rc)
	_, err = p.Sync(t.Context(), rc)
	if err == nil || !strings.Contains(err.Error(), "automatic empty-volume creation is refused") || !strings.Contains(err.Error(), "restore a backup into a new cluster") {
		t.Fatalf("missing single-member recovery refusal: %v", err)
	}
	allowed, err := p.CanClaimOperation(rc.Cluster)
	if err != nil || !allowed || b.services[name] != nil {
		t.Fatalf("single runtime fence: allowed=%v runtime=%+v err=%v", allowed, b.services[name], err)
	}
	s, err = load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	status := domain.ClusterStatus{}
	p.applyMySQLRuntimeRecoveryStatus(&status, s, time.Now())
	if !strings.Contains(status.Message, "automatic empty-volume creation is refused") || !strings.Contains(status.Message, "restore a backup into a new cluster") || len(status.Conditions) == 0 {
		t.Fatalf("missing single recovery guidance: %+v", status)
	}
	payload, _ := json.Marshal(map[string]string{"member": name})
	_, err = p.RunOperation(t.Context(), rc, &domain.Operation{ID: "single-replace", Kind: domain.OperationReplaceMember, Payload: payload})
	if err == nil || !strings.Contains(err.Error(), "single-member MySQL volume loss cannot be replaced") || !strings.Contains(err.Error(), "restore a backup into a new cluster or delete") {
		t.Fatalf("unclear single replacement refusal: %v", err)
	}
	rc.Cluster.Deleting = true
	done := false
	for range 40 {
		done, err = p.Cleanup(t.Context(), rc, domain.DeleteOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
	}
	if !done || b.services[name] != nil || b.services[volume] != nil {
		t.Fatalf("single cleanup incomplete: done=%v services=%v", done, b.services)
	}
}

func TestLostAfterImportAgentLossFence(t *testing.T) {
	for _, matched := range []bool{false, true} {
		t.Run(fmt.Sprintf("identity-matched=%t", matched), func(t *testing.T) {
			p, rc, b := setup(t, "single")
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			old := s.data()[0]
			old.Stage, old.ConfirmedVolumeLost = "imported", true
			identity := agentapi.VolumeIdentity{Member: old.Name, Volume: old.Volume, VolumeID: old.VolumeID}
			if !matched {
				identity.VolumeID = "foreign-volume"
			}
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if name == old.Name && r.URL.Path == "/v1/status" {
					json.NewEncoder(w).Encode(agentapi.Status{Volume: &agentapi.VolumeStatus{Identity: identity, Lost: true}})
					return true
				}
				return false
			}
			fenced, err := fenceLostRuntime(t.Context(), rc, old)
			if !matched {
				if err == nil || fenced || len(b.deleted) != 0 || old.LostRuntimeFence != nil {
					t.Fatalf("foreign agent evidence fenced runtime: fenced=%v err=%v deletes=%v", fenced, err, b.deleted)
				}
				return
			}
			if err != nil || fenced || old.LostRuntimeFence == nil || old.LostRuntimeFence.Op != nil || len(b.deleted) != 0 {
				t.Fatalf("agent loss did not record intent before deletion: member=%+v fenced=%v err=%v", old, fenced, err)
			}
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			p = restartLostAfterImportFixture(t, p, rc)
			s, err = load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			old = s.data()[0]
			fenced, err = fenceLostRuntime(t.Context(), rc, old)
			if err != nil || fenced || old.LostRuntimeFence.Op == nil || len(b.deleted) != 1 {
				t.Fatalf("persisted intent did not submit deletion: fenced=%v err=%v", fenced, err)
			}
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			restartLostAfterImportFixture(t, p, rc)
			s, err = load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			old = s.data()[0]
			b.action = func(w http.ResponseWriter, _ *http.Request, name string) bool {
				if name == old.Name {
					http.Error(w, "deleted agent", http.StatusServiceUnavailable)
					return true
				}
				return false
			}
			for range 2 {
				fenced, err = fenceLostRuntime(t.Context(), rc, old)
				if err != nil || !fenced || !old.LostRuntimeFence.Complete || len(b.deleted) != 1 {
					t.Fatalf("persisted delete did not settle without agent: fenced=%v err=%v deletes=%v", fenced, err, b.deleted)
				}
			}
		})
	}
}

type unreachableAgents struct {
	engine.AgentDialer
	member string
}

func (a unreachableAgents) Dial(ctx context.Context, ref domain.ClusterRef, name string) (*agentapi.Client, error) {
	if name == a.member {
		return nil, errors.New("dial tcp: connect: connection refused")
	}
	return a.AgentDialer.Dial(ctx, ref, name)
}

// A lost member's runtime is never restarted, so once it stops its agent cannot
// be reached again. Its persisted, identity-matched loss on the unchanged
// recorded volume suffices to delete exactly the recorded runtime, but only
// when that runtime is platform-stopped and the agent never reported the volume
// intact since. An agent that still answers, even with an HTTP error, must
// confirm the loss itself.
func TestLostAfterImportFenceWithStoppedAgent(t *testing.T) {
	for _, agent := range []string{"unreachable", "unreachable-running", "unreachable-after-verified", "http-error", "answers-not-lost"} {
		t.Run(agent, func(t *testing.T) {
			p, rc, b := setup(t, "single")
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			old := s.data()[0]
			old.Stage, old.ConfirmedVolumeLost = "imported", true
			id, volume := old.ServiceID, old.Volume
			if agent != "unreachable-running" {
				b.services[old.Name].Status = infra.StatusStopped
			}
			verified := agent == "answers-not-lost" || agent == "unreachable-after-verified"
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if name != old.Name {
					return false
				}
				if verified && r.URL.Path == "/v1/status" {
					json.NewEncoder(w).Encode(agentapi.Status{Volume: &agentapi.VolumeStatus{Identity: agentapi.VolumeIdentity{Member: old.Name, Volume: old.Volume, VolumeID: old.VolumeID}, Verified: true}})
					return true
				}
				http.Error(w, "agent error", http.StatusServiceUnavailable)
				return true
			}
			if agent == "unreachable-after-verified" {
				// The agent reports the volume intact once, then stops answering.
				if _, err := fenceLostRuntime(t.Context(), rc, old); err == nil || !old.LostVolumeVerified {
					t.Fatalf("intact report was not recorded: err=%v member=%+v", err, old)
				}
			}
			if strings.HasPrefix(agent, "unreachable") {
				rc.Agents = unreachableAgents{AgentDialer: rc.Agents, member: old.Name}
			}
			for pass := range 3 {
				fenced, err := fenceLostRuntime(t.Context(), rc, old)
				if agent != "unreachable" {
					if err == nil || fenced || len(b.deleted) != 0 || old.LostRuntimeFence != nil {
						t.Fatalf("loss was not confirmed but the runtime was fenced: fenced=%v err=%v deletes=%v", fenced, err, b.deleted)
					}
					return
				}
				if err != nil || fenced != (pass == 2) {
					t.Fatalf("pass %d: stopped lost agent blocked fencing: fenced=%v err=%v", pass, fenced, err)
				}
			}
			if len(b.deleted) != 1 || b.deleted[0] != old.Name || b.services[volume] == nil || old.ServiceID != "" || old.LostRuntimeFence.ServiceID != id {
				t.Fatalf("fence did not delete exactly the recorded runtime: deletes=%v member=%+v", b.deleted, old)
			}
		})
	}
}

// A confirmed loss that the member's own agent later contradicts stays latched
// but never wedges silently: the member's recovery reason names the
// contradiction and the operator action, and once the operator removes the
// runtime the fence completes without deleting anything itself.
func TestLostVolumeContradictionIsExplicit(t *testing.T) {
	p, rc, b := setup(t, "single")
	converge(t, p, rc, b)
	s, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	old := s.data()[0]
	old.Stage, old.ConfirmedVolumeLost = "imported", true
	old.RuntimeRecovery.Initialized, old.RuntimeRecovery.VolumeLost = true, true
	b.services[old.Name].Status = infra.StatusStopped
	b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
		if name == old.Name && r.URL.Path == "/v1/status" {
			json.NewEncoder(w).Encode(agentapi.Status{Volume: &agentapi.VolumeStatus{Identity: agentapi.VolumeIdentity{Member: old.Name, Volume: old.Volume, VolumeID: old.VolumeID}, Verified: true}})
			return true
		}
		return false
	}
	if _, err := p.recoverRuntimes(t.Context(), rc, s); err != nil {
		t.Fatal(err)
	}
	if !old.ConfirmedVolumeLost || !old.LostVolumeVerified || len(b.deleted) != 0 || !strings.Contains(old.RuntimeRecoveryReason, "later reported the volume intact") || !strings.Contains(old.RuntimeRecoveryReason, "replace-member") {
		t.Fatalf("contradiction not explicit or latch cleared: member=%+v deletes=%v", old, b.deleted)
	}
	if err := save(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	status, err := p.Status(t.Context(), rc)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, c := range status.Conditions {
		found = found || c.Type == "VolumeReplacementSafe" && c.Status == "False" && strings.Contains(c.Message, "later reported the volume intact")
	}
	if !found {
		t.Fatalf("status hides the contradiction: %+v", status.Conditions)
	}
	// The operator removes the runtime; its agent is then unreachable.
	delete(b.services, old.Name)
	rc.Agents = unreachableAgents{AgentDialer: rc.Agents, member: old.Name}
	for pass := range 2 {
		fenced, err := fenceLostRuntime(t.Context(), rc, old)
		if err != nil || fenced != (pass == 1) {
			t.Fatalf("pass %d: removed runtime did not complete the fence: fenced=%v err=%v", pass, fenced, err)
		}
	}
	if len(b.deleted) != 0 || !lostRuntimeFenced(old) {
		t.Fatalf("fence deleted or did not complete: deletes=%v member=%+v", b.deleted, old)
	}
}

// A fence that cannot proceed holds only that member: later members' runtime
// recovery (and the rest of Sync) still runs.
func TestLostRuntimeFenceErrorDoesNotStopRecovery(t *testing.T) {
	p, rc, b := setupPXC(t)
	converge(t, p, rc, b)
	s, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	lost, stopped := s.data()[0], s.data()[1]
	lost.Stage, lost.ConfirmedVolumeLost, lost.ServiceID = "imported", true, ""
	lost.RuntimeRecovery.Initialized = true
	b.services[stopped.Name].Status = infra.StatusStopped
	backend := &fullOutageBackend{fakeBackend: b}
	rc.Backend = backend
	busy, err := p.recoverRuntimes(t.Context(), rc, s)
	if err != nil || !busy || len(backend.starts) != 1 || backend.starts[0] != stopped.Name {
		t.Fatalf("fence error stopped recovery of later members: busy=%v err=%v starts=%v", busy, err, backend.starts)
	}
	if !strings.Contains(lost.RuntimeRecoveryReason, lost.Name) || !strings.Contains(lost.RuntimeRecoveryReason, "identity is unknown") || lostRuntimeFenced(lost) {
		t.Fatalf("fence failure not recorded or fenced anyway: %+v", lost)
	}
	if err := save(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	if allowed, err := p.CanClaimOperation(rc.Cluster); err != nil || allowed {
		t.Fatalf("unfenced lost member released the claim gate: allowed=%v err=%v", allowed, err)
	}
}

func TestLostAfterImportFenceIdentity(t *testing.T) {
	for _, changedRuntime := range []bool{false, true} {
		t.Run(fmt.Sprintf("runtime-changed=%t", changedRuntime), func(t *testing.T) {
			p, rc, b := setup(t, "single")
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			old := s.data()[0]
			old.Stage, old.ConfirmedVolumeLost = "imported", true
			if changedRuntime {
				rc.Backend = physicallyLostBackend{fakeBackend: b, volume: old.Volume, volumeID: old.VolumeID}
				b.services[old.Name].ID = "foreign-runtime"
				old.LostRuntimeFence = &lostRuntimeFence{ServiceID: old.ServiceID, Complete: true}
			}
			fenced, err := fenceLostRuntime(t.Context(), rc, old)
			if err == nil || fenced || len(b.stopped) != 0 || old.LostRuntimeFence != nil {
				t.Fatalf("unconfirmed identity fenced runtime: fenced=%v err=%v stops=%v fence=%+v", fenced, err, b.stopped, old.LostRuntimeFence)
			}
		})
	}
}

type hiddenLostRuntimeBackend struct {
	*fakeBackend
	hidden string
	reads  *int
}

func (b hiddenLostRuntimeBackend) GetService(ctx context.Context, name string) (*infra.Service, error) {
	if b.reads != nil {
		*b.reads++
	}
	if name == b.hidden {
		return nil, nil
	}
	return b.fakeBackend.GetService(ctx, name)
}

func (b hiddenLostRuntimeBackend) GetServiceByID(ctx context.Context, name, _ string) (*infra.Service, error) {
	if b.reads != nil {
		*b.reads++
	}
	return b.fakeBackend.GetService(ctx, name)
}

func TestLostAfterImportFenceRequiresRuntimeIdentityAbsence(t *testing.T) {
	for _, complete := range []bool{false, true} {
		for _, emptyID := range []bool{false, true} {
			t.Run(fmt.Sprintf("complete=%t/empty-id=%t", complete, emptyID), func(t *testing.T) {
				p, rc, b := setup(t, "single")
				converge(t, p, rc, b)
				s, err := load(rc.Cluster)
				if err != nil {
					t.Fatal(err)
				}
				old := s.data()[0]
				old.Stage, old.ConfirmedVolumeLost = "imported", true
				if emptyID {
					old.ServiceID = ""
				}
				old.LostRuntimeFence = &lostRuntimeFence{ServiceID: old.ServiceID, Complete: complete}
				rc.Backend = hiddenLostRuntimeBackend{fakeBackend: b, hidden: old.Name}
				fenced, err := fenceLostRuntime(t.Context(), rc, old)
				if err == nil || fenced || old.LostRuntimeFence != nil && old.LostRuntimeFence.Complete || len(b.stopped) != 0 || len(b.deleted) != 0 {
					t.Fatalf("hostname absence fenced live runtime: fenced=%v err=%v fence=%+v", fenced, err, old.LostRuntimeFence)
				}
				if err := save(rc.Cluster, s); err != nil {
					t.Fatal(err)
				}
				allowed, err := p.CanClaimOperation(rc.Cluster)
				if err != nil || allowed {
					t.Fatalf("unverified absence released gate: allowed=%v err=%v", allowed, err)
				}
			})
		}
	}
}

func TestLostAfterImportDeleteFenceRetry(t *testing.T) {
	p, rc, b := setup(t, "single")
	converge(t, p, rc, b)
	s, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	old := s.data()[0]
	old.Stage, old.ConfirmedVolumeLost = "imported", true
	backend := &lostAfterImportBackend{
		physicallyLostBackend: physicallyLostBackend{fakeBackend: b, volume: old.Volume, volumeID: old.VolumeID},
		deleteName:            old.Name, failDelete: true,
	}
	rc.Backend = backend
	for tick := range 5 {
		if tick == 3 {
			backend.failDelete = false
		}
		fenced, err := fenceLostRuntime(t.Context(), rc, old)
		if err != nil || fenced != (tick == 4) {
			t.Fatalf("delete retry tick %d: fenced=%v err=%v", tick, fenced, err)
		}
		if err := save(rc.Cluster, s); err != nil {
			t.Fatal(err)
		}
		p = restartLostAfterImportFixture(t, p, rc)
		s, err = load(rc.Cluster)
		if err != nil {
			t.Fatal(err)
		}
		old = s.data()[0]
	}
	if backend.deleteCalls != 2 || old.ServiceID != "" || !old.LostRuntimeFence.Complete {
		t.Fatalf("failed delete did not retry exactly once: calls=%d member=%+v", backend.deleteCalls, old)
	}
}

func TestLostAfterImportCompletedFenceRejectsForeignRuntime(t *testing.T) {
	for _, hidden := range []bool{false, true} {
		t.Run(fmt.Sprintf("hidden=%t", hidden), func(t *testing.T) {
			p, rc, b := setup(t, "single")
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			old := s.data()[0]
			id := old.ServiceID
			old.Stage, old.ConfirmedVolumeLost, old.ServiceID = "imported", true, ""
			old.LostRuntimeFence = &lostRuntimeFence{ServiceID: id, Complete: true}
			b.services[old.Name].ID = "foreign-runtime"
			reads := 0
			backend := hiddenLostRuntimeBackend{fakeBackend: b, reads: &reads}
			if hidden {
				backend.hidden = old.Name
			}
			rc.Backend = backend
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			p = restartLostAfterImportFixture(t, p, rc)
			s, err = load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			old = s.data()[0]
			for range 2 {
				fenced, err := fenceLostRuntime(t.Context(), rc, old)
				if err != nil || !fenced || reads != 0 {
					t.Fatalf("complete fence performed backend reads: fenced=%v err=%v reads=%d", fenced, err, reads)
				}
			}
			allowed, err := p.CanClaimOperation(rc.Cluster)
			reason, reasonErr := p.OperationClaimWaitReason(rc.Cluster)
			if err != nil || !allowed || reasonErr != nil || reason != "" {
				t.Fatalf("persisted complete fence did not release gate: allowed=%v reason=%q err=%v", allowed, reason, err)
			}
			if err := verifyMember(t.Context(), rc, old); err == nil {
				t.Fatal("retirement adopted a foreign runtime after completed loss fencing")
			}
			if _, err := p.Cleanup(t.Context(), rc, domain.DeleteOptions{}); err == nil || len(b.stopped) != 0 || len(b.deleted) != 0 {
				t.Fatalf("cleanup touched foreign runtime: err=%v stops=%v deletes=%v", err, b.stopped, b.deleted)
			}
		})
	}
}

func TestLostAfterImportAmbiguousDeleteResumesWithoutAgent(t *testing.T) {
	p, rc, b := setup(t, "single")
	converge(t, p, rc, b)
	s, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	old := s.data()[0]
	old.Stage, old.ConfirmedVolumeLost = "imported", true
	identity := agentapi.VolumeIdentity{Member: old.Name, Volume: old.Volume, VolumeID: old.VolumeID}
	b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
		if name == old.Name && r.URL.Path == "/v1/status" {
			json.NewEncoder(w).Encode(agentapi.Status{Volume: &agentapi.VolumeStatus{Identity: identity, Lost: true}})
			return true
		}
		return false
	}
	backend := &lostAfterImportBackend{physicallyLostBackend: physicallyLostBackend{fakeBackend: b}, deleteName: old.Name, ambiguousDelete: true}
	rc.Backend = backend
	fenced, err := fenceLostRuntime(t.Context(), rc, old)
	if err != nil || fenced || b.services[old.Name] == nil || backend.deleteCalls != 0 {
		t.Fatalf("deletion was submitted before intent persistence: fenced=%v err=%v", fenced, err)
	}
	if err := save(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	restartLostAfterImportFixture(t, p, rc)
	s, err = load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	old = s.data()[0]
	fenced, err = fenceLostRuntime(t.Context(), rc, old)
	if err != context.DeadlineExceeded || fenced || b.services[old.Name] != nil {
		t.Fatalf("ambiguous deletion fixture: fenced=%v err=%v", fenced, err)
	}
	// Crash without persisting the submission result; reload only the intent
	// committed to SQLite on the previous reconciliation.
	rc.Cluster, err = rc.Store.GetCluster(t.Context(), rc.Cluster.Ref())
	if err != nil {
		t.Fatal(err)
	}
	s, err = load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	old = s.data()[0]
	b.action = func(w http.ResponseWriter, _ *http.Request, name string) bool {
		if name == old.Name {
			http.Error(w, "deleted agent", http.StatusServiceUnavailable)
			return true
		}
		return false
	}
	fenced, err = fenceLostRuntime(t.Context(), rc, old)
	if err != nil || !fenced || old.ServiceID != "" || !old.LostRuntimeFence.Complete || backend.deleteCalls != 1 {
		t.Fatalf("ambiguous delete did not resume from intent: fenced=%v err=%v member=%+v calls=%d", fenced, err, old, backend.deleteCalls)
	}
}

func restartLostAfterImportFixture(t *testing.T, p *Core, rc *engine.Context) *Core {
	t.Helper()
	if err := rc.Store.(*store.Store).UpdateClusterState(t.Context(), rc.Cluster); err != nil {
		t.Fatal(err)
	}
	cluster, err := rc.Store.GetCluster(t.Context(), rc.Cluster.Ref())
	if err != nil {
		t.Fatal(err)
	}
	rc.Cluster = cluster
	return New(p.options)
}
