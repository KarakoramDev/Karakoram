// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/infra"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

const reimportedRuntimeID = "demop1-reimported"

// zeropsLifecycleBackend adds the Zerops lifecycle semantics the generic fake
// omits: an imported runtime stays READY_TO_DEPLOY until its first deploy, the
// platform refuses to stop such a never-deployed service stack, and a delete
// can stay DELETING for a while or fail.
type zeropsLifecycleBackend struct {
	*lostReplaceBackend
	// deletePolls is how many observations a delete stays DELETING.
	deletePolls int
	// failDeletes is how many deletes fail, restoring the prior status.
	failDeletes int
	deleting    map[string]*zeropsDelete
	outcomes    map[string]string
	serial      int
}

type zeropsDelete struct {
	op    string
	polls int
	fail  bool
	prior string
}

func (b *zeropsLifecycleBackend) progress(name string) {
	d := b.deleting[name]
	if d == nil {
		return
	}
	if d.polls > 0 {
		d.polls--
		return
	}
	delete(b.deleting, name)
	if d.fail {
		b.services[name].Status = d.prior
		b.outcomes[d.op] = "failed"
		return
	}
	delete(b.services, name)
	delete(b.deployed, name)
	b.outcomes[d.op] = "done"
}

func (b *zeropsLifecycleBackend) GetService(ctx context.Context, name string) (*infra.Service, error) {
	b.progress(name)
	return b.lostReplaceBackend.GetService(ctx, name)
}

func (b *zeropsLifecycleBackend) OpStatus(ctx context.Context, op infra.Op) (infra.OpState, error) {
	if op.Kind != "zerops-delete" {
		return b.lostReplaceBackend.OpStatus(ctx, op)
	}
	b.progress(op.Hostname)
	switch b.outcomes[op.ID] {
	case "done":
		return infra.OpState{Done: true}, nil
	case "failed":
		return infra.OpState{Done: true, Failed: true}, nil
	}
	return infra.OpState{}, nil
}

func (b *zeropsLifecycleBackend) ImportServices(ctx context.Context, specs []infra.ServiceSpec) (infra.Op, error) {
	op, err := b.lostReplaceBackend.ImportServices(ctx, specs)
	for _, spec := range specs {
		service := b.services[spec.Hostname]
		if err != nil || spec.Kind != infra.KindRuntime || service == nil {
			continue
		}
		service.Status = infra.StatusReadyToDeploy
		if spec.Hostname == b.lost {
			// A recreated stack gets a new platform identity.
			service.ID = reimportedRuntimeID
			op.Services[spec.Hostname] = reimportedRuntimeID
		}
	}
	return op, err
}

func (b *zeropsLifecycleBackend) Stop(ctx context.Context, name string) (infra.Op, error) {
	if service := b.services[name]; service != nil && service.Status == infra.StatusReadyToDeploy {
		b.actions = append(b.actions, "runtime-stop-refused:"+name)
		return infra.Op{}, &infra.RejectedError{Code: "serviceStackIsReadyToDeploy", Message: "Service stack is ready to deploy"}
	}
	return b.lostReplaceBackend.Stop(ctx, name)
}

func (b *zeropsLifecycleBackend) Deploy(ctx context.Context, name string, d infra.Deployment) (infra.Op, error) {
	if b.services[name] == nil {
		b.actions = append(b.actions, "deploy-missing:"+name)
		return infra.Op{}, fmt.Errorf("zerops: service %s not found: %w", name, infra.ErrNotFound)
	}
	return b.lostReplaceBackend.Deploy(ctx, name, d)
}

func (b *zeropsLifecycleBackend) SetResources(ctx context.Context, name string, r domain.Resources) (infra.Op, error) {
	if b.services[name] == nil {
		b.actions = append(b.actions, "deploy-missing:"+name)
		return infra.Op{}, fmt.Errorf("zerops: service %s not found: %w", name, infra.ErrNotFound)
	}
	return b.lostReplaceBackend.SetResources(ctx, name, r)
}

func (b *zeropsLifecycleBackend) DeleteServiceByID(ctx context.Context, name, id string) (infra.Op, error) {
	b.actions = append(b.actions, "delete-id:"+name+":"+id)
	service := b.services[name]
	if service == nil || b.deletePolls == 0 && b.failDeletes == 0 {
		return b.lostReplaceBackend.DeleteServiceByID(ctx, name, id)
	}
	if service.ID != id {
		return infra.Op{}, infra.ErrConflict
	}
	if b.deleting == nil {
		b.deleting, b.outcomes = map[string]*zeropsDelete{}, map[string]string{}
	}
	b.serial++
	d := &zeropsDelete{op: fmt.Sprintf("delete-%d", b.serial), polls: b.deletePolls, fail: b.failDeletes > 0, prior: service.Status}
	if d.fail {
		b.failDeletes--
	}
	b.deleting[name] = d
	service.Status = infra.StatusDeleting
	return infra.Op{ID: d.op, Kind: "zerops-delete", ServiceID: id, Hostname: name}, nil
}

// loseAfterImport reproduces the live sequence: the runtime is deleted,
// runtime recovery re-imports it onto the retained volume (never deployed),
// then the volume is deleted and its loss enqueues automatic replacement.
func loseAfterImport(t *testing.T) *lostReplaceFixture {
	t.Helper()
	f := newLostReplaceFixture(t, false)
	f.rc.Backend = &zeropsLifecycleBackend{lostReplaceBackend: f.b}
	s, err := load(f.rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	volume := s.find(f.b.lost).Volume
	delete(f.b.services, f.b.lost)
	f.etcd.dead[f.b.lost] = true
	f.rc.Agents = retirementAgents{AgentDialer: f.rc.Agents, unreachable: f.b.lost}
	imported := false
	for range 10 {
		s, err = load(f.rc.Cluster)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.p.recoverRuntimes(t.Context(), f.rc, s); err != nil {
			t.Fatal(err)
		}
		if err := save(f.rc.Cluster, s); err != nil {
			t.Fatal(err)
		}
		m := s.find(f.b.lost)
		if m.Stage == "imported" && m.RuntimeRecovery.Op == nil && m.RuntimeRecovery.ImportPlan == nil {
			imported = true
			break
		}
	}
	runtime := f.b.services[f.b.lost]
	if !imported || runtime == nil || runtime.ID != reimportedRuntimeID || runtime.Status != infra.StatusReadyToDeploy {
		t.Fatalf("runtime recovery did not re-import the runtime: %+v", runtime)
	}
	if m := s.find(f.b.lost); m.ServiceID != reimportedRuntimeID || m.RuntimeRecovery.VolumeLost {
		t.Fatalf("re-imported identity not recorded: service=%q lost=%v", m.ServiceID, m.RuntimeRecovery.VolumeLost)
	}
	delete(f.b.services, volume)
	busy, err := f.p.recoverRuntimes(t.Context(), f.rc, s)
	if err != nil || !busy || !s.find(f.b.lost).RuntimeRecovery.VolumeLost {
		t.Fatalf("volume loss after import not admitted: busy=%v err=%v", busy, err)
	}
	if err := save(f.rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	ops, err := f.rc.Store.(*store.Store).ListOperations(t.Context(), f.rc.Cluster.Ref())
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range ops {
		if op.Kind == domain.OperationReplaceMember && strings.HasPrefix(op.ID, "volume-recovery-") {
			f.op = &op
		}
	}
	if f.op == nil {
		t.Fatal("volume loss did not enqueue automatic replacement")
	}
	f.b.actions = nil
	return f
}

func (f *lostReplaceFixture) assertReimportFenced(t *testing.T) {
	t.Helper()
	f.assertReimportDeleted(t, 1)
}

func (f *lostReplaceFixture) assertReimportDeleted(t *testing.T, want int) {
	t.Helper()
	deleted := "delete-id:" + f.b.lost + ":" + reimportedRuntimeID
	deletes := 0
	for _, action := range f.b.actions {
		switch {
		case action == deleted:
			deletes++
		case strings.HasPrefix(action, "runtime-stop"):
			t.Fatal("never-deployed runtime was stopped instead of deleted by identity", f.b.actions)
		case action == "deploy:"+f.b.lost || strings.HasPrefix(action, "deploy-missing:"):
			t.Fatal("lost member runtime was deployed", f.b.actions)
		case strings.HasPrefix(action, "delete-id:"+f.b.lost+":") || strings.HasPrefix(action, "delete-id:"+f.b.lost+"v:"):
			t.Fatal("deleted an identity other than the recorded runtime", f.b.actions)
		}
	}
	if deletes != want {
		t.Fatalf("recorded runtime deleted %d times, want %d: %v", deletes, want, f.b.actions)
	}
	remove := slices.Index(f.b.actions, "remove::"+f.oldID)
	if remove < 0 || remove < slices.Index(f.b.actions, deleted) {
		t.Fatal("voter removed before the re-imported runtime was confirmed absent", f.b.actions)
	}
}

// Live v0.5.0 candidate: runtime deleted, re-imported READY_TO_DEPLOY, volume
// then deleted. Every replacement attempt failed on Zerops refusing to stop
// the never-deployed runtime (serviceStackIsReadyToDeploy), so the etcd voter
// was never evicted and the successor never provisioned.
func TestLostAfterImportReplacesReimportedMember(t *testing.T) {
	f := loseAfterImport(t)
	f.finish(t)
	f.assertFinished(t)
	f.assertReimportFenced(t)
}

// A control-plane crash after the exact-identity delete was submitted but
// before its receipt persisted resumes from the deletion intent without a
// second deletion.
func TestLostAfterImportDeleteSurvivesCPRestart(t *testing.T) {
	for _, polls := range []int{0, 4} {
		t.Run(fmt.Sprintf("deleting-%d", polls), func(t *testing.T) {
			f := loseAfterImport(t)
			f.rc.Backend.(*zeropsLifecycleBackend).deletePolls = polls
			crashed := false
			for range 40 {
				before, err := load(f.rc.Cluster)
				if err != nil {
					t.Fatal(err)
				}
				checkpoint := slices.Clone(f.op.Checkpoint)
				actions := len(f.b.actions)
				if _, err := f.tick(t); err != nil {
					t.Fatal(err)
				}
				if slices.ContainsFunc(f.b.actions[actions:], func(a string) bool { return strings.HasPrefix(a, "delete-id:") }) {
					if err := save(f.rc.Cluster, before); err != nil {
						t.Fatal(err)
					}
					f.op.Checkpoint = checkpoint
					crashed = true
					break
				}
			}
			if !crashed {
				t.Fatal("never reached the deletion crash window", f.b.actions)
			}
			f.finish(t)
			f.assertFinished(t)
			f.assertReimportFenced(t)
		})
	}
}

// A failed platform delete is retried through every deletion check; an
// in-flight delete is awaited, never resubmitted.
func TestLostAfterImportRetriesFailedDelete(t *testing.T) {
	f := loseAfterImport(t)
	backend := f.rc.Backend.(*zeropsLifecycleBackend)
	backend.deletePolls, backend.failDeletes = 2, 1
	for range 200 {
		result, err := f.tick(t)
		if err != nil && !strings.Contains(err.Error(), "deleting never-deployed runtime") {
			t.Fatalf("unexpected failure: %v; actions=%v", err, f.b.actions)
		}
		if result.Done {
			break
		}
	}
	f.assertFinished(t)
	f.assertReimportDeleted(t, 2)
}

// The runtime is never deleted while the volume loss can't be re-confirmed,
// or while the agent's reachability is unproven.
func TestLostAfterImportRefusesUnconfirmedDeletion(t *testing.T) {
	for _, tc := range []string{"volume-reappeared", "agent-dial-local-error"} {
		t.Run(tc, func(t *testing.T) {
			f := loseAfterImport(t)
			var old *member
			for range 30 {
				if _, err := f.tick(t); err != nil {
					t.Fatal(err)
				}
				s, _ := load(f.rc.Cluster)
				if old = s.find(f.b.lost); old.Retirement == "runtime-delete" {
					break
				}
			}
			if old.Retirement != "runtime-delete" || slices.ContainsFunc(f.b.actions, func(a string) bool { return strings.HasPrefix(a, "delete") }) {
				t.Fatal("deletion intent not reached before submission", f.b.actions)
			}
			want := engine.ErrUnavailable
			switch tc {
			case "volume-reappeared":
				f.b.services[old.Volume] = &infra.Service{ID: old.VolumeID, Hostname: old.Volume, Kind: infra.KindVolume, Status: infra.StatusActive}
			case "agent-dial-local-error":
				f.rc.Agents = localDialFailure{AgentDialer: f.rc.Agents, member: f.b.lost}
				want = errLocalDial
			}
			refused := false
			for range 20 {
				if _, err := f.tick(t); err != nil {
					if !errors.Is(err, want) {
						t.Fatal(err)
					}
					refused = true
				}
			}
			if !refused || f.b.services[f.b.lost] == nil {
				t.Fatal("deletion was not refused")
			}
			for _, action := range f.b.actions {
				if strings.HasPrefix(action, "delete") || strings.HasPrefix(action, "remove:") || strings.HasPrefix(action, "add-learner:") {
					t.Fatal("unconfirmed loss allowed destructive progress", f.b.actions)
				}
			}
		})
	}
}

// Live v0.5.0 follow-up: after the refused stops, the re-imported runtime was
// deleted on the platform while replace-member was still running. The voter
// was evicted and the successor imported, but every Sync then tried to deploy
// the lost member onto the missing service ("zerops: service ... not found"),
// so the successor was never deployed. The absent recorded runtime must
// complete the fence and the successor must deploy and join.
func TestLostAfterImportRuntimeDeletedDuringReplacement(t *testing.T) {
	f := loseAfterImport(t)
	f.b.actions = nil
	// v0.5.0's attempts left the "runtime-stop" checkpoint behind.
	refused := false
	for range 10 {
		if _, err := f.tick(t); err != nil {
			if !strings.Contains(err.Error(), "serviceStackIsReadyToDeploy") {
				t.Fatal(err)
			}
			refused = true // v0.5.0 behavior
			break
		}
		s, _ := load(f.rc.Cluster)
		if s.find(f.b.lost).Retirement == "runtime-delete" {
			s.find(f.b.lost).Retirement = "runtime-stop"
			if err := save(f.rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			refused = true
			break
		}
	}
	if !refused {
		t.Fatal("never reached the refused stop checkpoint", f.b.actions)
	}
	// The operator deletes the never-deployed runtime on the platform.
	delete(f.b.services, f.b.lost)
	joined := false
	for range 200 {
		result, err := f.tick(t)
		if err != nil {
			t.Fatalf("replacement failed after platform deletion: %v; actions=%v", err, f.b.actions)
		}
		if s, _ := load(f.rc.Cluster); s.Replacement != nil && s.Replacement.Stage == "join" {
			joined = true
		}
		if result.Done {
			break
		}
	}
	if !joined {
		t.Fatal("replacement never reached the join stage", f.b.actions)
	}
	f.assertFinished(t)
	for _, action := range f.b.actions {
		if strings.HasPrefix(action, "deploy-missing:") || strings.HasPrefix(action, "delete-id:") || strings.HasPrefix(action, "runtime-stop") {
			t.Fatal("absent runtime was deployed, deleted or stopped", f.b.actions)
		}
	}
}

var errLocalDial = errors.New("agent credentials unavailable")

// localDialFailure fails before any connection to one member's agent, the way
// a credential store error does; it proves nothing about the agent.
type localDialFailure struct {
	engine.AgentDialer
	member string
}

func (a localDialFailure) Dial(ctx context.Context, ref domain.ClusterRef, member string) (*agentapi.Client, error) {
	if member == a.member {
		return nil, errLocalDial
	}
	return a.AgentDialer.Dial(ctx, ref, member)
}

// An operator replace-member queued behind the automatic recovery converges
// on its result instead of failing or allocating a second successor.
func TestLostAfterImportOperatorReplaceConverges(t *testing.T) {
	f := loseAfterImport(t)
	auto := f.op
	f.finish(t)
	s, err := load(f.rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	members := len(s.Members)
	payload, _ := json.Marshal(map[string]string{"member": f.b.lost})
	f.op = &domain.Operation{ID: "operator-replace", Kind: domain.OperationReplaceMember, Payload: payload}
	actions := len(f.b.actions)
	result, err := f.tick(t)
	if err != nil || !result.Done {
		t.Fatalf("queued operator replacement did not converge: done=%v err=%v", result.Done, err)
	}
	if !strings.Contains(result.Message, auto.ID) || !strings.Contains(result.Message, f.b.lost) {
		t.Fatalf("converged replacement does not name the completed recovery: %q", result.Message)
	}
	s, _ = load(f.rc.Cluster)
	if len(s.Members) != members || s.Replacement != nil || len(f.b.actions) != actions {
		t.Fatal("converged replacement did new work", f.b.actions[actions:])
	}
	f.assertFinished(t)
	// A different, unknown member still fails validation.
	payload, _ = json.Marshal(map[string]string{"member": "demop9"})
	f.op = &domain.Operation{ID: "operator-unknown", Kind: domain.OperationReplaceMember, Payload: payload}
	if _, err := f.tick(t); !errors.Is(err, engine.ErrInvalid) {
		t.Fatalf("unknown member replacement: %v", err)
	}
}

// The fence never deletes a service whose ID differs from the recorded one.
func TestLostAfterImportRefusesForeignRuntime(t *testing.T) {
	f := loseAfterImport(t)
	foreign := *f.b.services[f.b.lost]
	foreign.ID = "foreign-id"
	foreign.Ownership = map[string]string{}
	f.b.services[f.b.lost] = &foreign
	conflict := false
	for range 20 {
		if _, err := f.tick(t); err != nil {
			if !errors.Is(err, engine.ErrConflict) {
				t.Fatal(err)
			}
			conflict = true
		}
	}
	if !conflict || f.b.services[f.b.lost] == nil || f.b.services[f.b.lost].ID != "foreign-id" {
		t.Fatal("foreign runtime was not preserved behind a conflict")
	}
	for _, action := range f.b.actions {
		if strings.HasPrefix(action, "delete") || strings.HasPrefix(action, "remove:") || strings.HasPrefix(action, "add-learner:") {
			t.Fatal("foreign runtime allowed destructive progress", f.b.actions)
		}
	}
}

// While the lost member's own agent still answers, nothing is deleted.
func TestLostAfterImportWaitsWhileAgentAnswers(t *testing.T) {
	f := loseAfterImport(t)
	f.rc.Agents = f.rc.Agents.(retirementAgents).AgentDialer
	waiting := false
	for range 20 {
		if _, err := f.tick(t); err != nil {
			if !errors.Is(err, engine.ErrUnavailable) {
				t.Fatal(err)
			}
			waiting = true
		}
	}
	if !waiting || f.b.services[f.b.lost] == nil {
		t.Fatal("answering agent did not hold the fence")
	}
	for _, action := range f.b.actions {
		if strings.HasPrefix(action, "delete") || strings.HasPrefix(action, "remove:") || strings.HasPrefix(action, "add-learner:") {
			t.Fatal("answering agent allowed destructive progress", f.b.actions)
		}
	}
	f.rc.Agents = retirementAgents{AgentDialer: f.rc.Agents, unreachable: f.b.lost}
	f.finish(t)
	f.assertFinished(t)
	f.assertReimportFenced(t)
}

// Cancelling (or failing) the automatic recovery after the deletion intent
// rolls back only the successor; a new replace-member resumes the persisted
// fence of the predecessor and completes without a second deletion. The
// v0.5.0 variant resumes the "runtime-stop" checkpoint that v0.5.0 left
// behind after its refused stop, as after an upgrade.
func TestLostAfterImportCancelAndRetry(t *testing.T) {
	for _, retirement := range []string{"runtime-delete", "runtime-stop"} {
		t.Run(retirement, func(t *testing.T) { lostAfterImportCancelAndRetry(t, retirement) })
	}
}

func lostAfterImportCancelAndRetry(t *testing.T, retirement string) {
	f := loseAfterImport(t)
	reached := false
	for range 30 {
		if _, err := f.tick(t); err != nil {
			t.Fatal(err)
		}
		s, _ := load(f.rc.Cluster)
		if old := s.find(f.b.lost); old.Retirement == "runtime-delete" {
			if old.RetirementOp != nil || f.b.services[f.b.lost] == nil {
				t.Fatal("deletion submitted before its intent persisted", f.b.actions)
			}
			old.Retirement = retirement
			if err := save(f.rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			reached = true
			break
		}
	}
	if !reached {
		t.Fatal("never persisted the deletion intent", f.b.actions)
	}
	if result, err := f.p.CancelOperation(t.Context(), f.rc, f.op); err != nil || !result.Done {
		t.Fatal("cancel failed", err)
	}
	for range 30 {
		if _, err := f.p.Sync(t.Context(), f.rc); err != nil {
			t.Fatal(err)
		}
		s, _ := load(f.rc.Cluster)
		if s.Replacement == nil {
			break
		}
	}
	s, _ := load(f.rc.Cluster)
	if s.Replacement != nil || s.find("demop3") != nil || s.find(f.b.lost).Retirement != retirement {
		t.Fatal("cancelled recovery did not roll back only the successor")
	}
	payload, _ := json.Marshal(map[string]string{"member": f.b.lost})
	f.op = &domain.Operation{ID: "operator-retry", Kind: domain.OperationReplaceMember, Payload: payload}
	f.finish(t)
	f.assertFinished(t)
	f.assertReimportFenced(t)
}
