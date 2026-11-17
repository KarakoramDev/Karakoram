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
	"sync/atomic"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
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
		return nil, nil // Name inventory omits a still-running recorded ID.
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
	for _, provider := range []string{"mysql", "pxc"} {
		for _, kind := range []string{"absent", "transient", "inventory-race", "inventory-omission"} {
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

func TestMySQLProxyAbsentRuntime(t *testing.T) {
	p, rc, b := setup(t, "group")
	converge(t, p, rc, b)
	s, _ := load(rc.Cluster)
	for _, m := range s.Members {
		if m.Role != "proxy" {
			continue
		}
		delete(b.services, m.Name)
		rc.Backend = absentRuntimeBackend{fakeBackend: b, member: m.Name, failure: infra.ErrNotFound}
		status, err := p.Status(t.Context(), rc)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range status.Conditions {
			if c.Type == "MemberRuntimeAbsent" && c.Key == m.Name {
				return
			}
		}
		t.Fatal("absent proxy did not publish its condition")
	}
	t.Fatal("proxy fixture missing")
}

func TestPXCAbsentRuntimeCannotVoteGTID(t *testing.T) {
	p, rc, b := setupPXC(t)
	converge(t, p, rc, b)
	s, _ := load(rc.Cluster)
	before := s.LastGTIDSafeAt
	for _, m := range s.data()[:2] {
		delete(b.services, m.Name) // Logical Galera endpoints remain positive.
	}
	rc.Backend = missingRuntimeInventory{b}
	ctx := engine.WithObservationPass(t.Context())
	if _, err := p.Status(ctx, rc); err != nil {
		t.Fatal(err)
	}
	// Status prefetched raw Galera replies concurrently. Neither their pass
	// cache nor a subsequent continuity check may revive the absent votes.
	current, _ := load(rc.Cluster)
	if err := checkPXCQuorumGTIDs(ctx, rc, current); err == nil {
		t.Fatal("same-pass cached absent endpoints restored a quorum")
	}
	after, _ := load(rc.Cluster)
	if !after.LastGTIDSafeAt.Equal(before) {
		t.Fatal("absent stale endpoints advanced GTID continuity")
	}
}

type missingRuntimeInventory struct{ *fakeBackend }

func (b missingRuntimeInventory) Containers(ctx context.Context, name string) ([]infra.Container, error) {
	if b.services[name] == nil {
		return nil, infra.ErrNotFound
	}
	return b.fakeBackend.Containers(ctx, name)
}

func TestAbsentRuntimeCannotDonateCloneOrSST(t *testing.T) {
	for _, provider := range []string{"mysql", "pxc"} {
		t.Run(provider, func(t *testing.T) {
			var p *Core
			var rc *engine.Context
			var b *fakeBackend
			if provider == "pxc" {
				p, rc, b = setupPXC(t)
			} else {
				p, rc, b = setup(t, "group")
			}
			converge(t, p, rc, b)
			s, _ := load(rc.Cluster)
			old := s.find(s.Formation.Seed)
			op := &domain.Operation{ID: "replace-donor", Kind: domain.OperationReplaceMember, Payload: json.RawMessage(`{"member":"` + old.Name + `"}`)}
			result, err := p.RunOperation(t.Context(), rc, op)
			if err != nil || result.Step != "join" {
				t.Fatalf("replacement entry: %+v %v", result, err)
			}
			var target *member
			for range 80 {
				if _, err := p.Sync(t.Context(), rc); err != nil {
					t.Fatal(err)
				}
				b.apply(t, p, rc)
				s, _ = load(rc.Cluster)
				target = s.find(s.Replacement.New)
				if target.Stage == "deployed" {
					break
				}
			}
			if target == nil || target.Stage != "deployed" || target.ServiceID == "" {
				t.Fatal("replacement did not provision its joining member")
			}
			delete(b.services, old.Name)
			target.Initialized, target.CloneDone = false, false
			if provider == "pxc" {
				target.GaleraJoinFence, target.GaleraSSTDonor = true, old.Name
			}
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			config, err := p.MemberConfig(t.Context(), rc, target.Name)
			if provider == "pxc" {
				if err == nil {
					t.Fatal("published SST pin to absent donor")
				}
				target.GaleraSSTDonor = ""
				if err := save(rc.Cluster, s); err != nil {
					t.Fatal(err)
				}
				config, err := p.MemberConfig(t.Context(), rc, target.Name)
				if err != nil {
					t.Fatal(err)
				}
				var spec myspec.Spec
				if err := json.Unmarshal(config.EngineSpec, &spec); err != nil {
					t.Fatal(err)
				}
				for _, peer := range spec.Galera.Peers {
					if peer.Name == old.Name {
						t.Fatal("published absent Galera seed/donor peer")
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var spec myspec.Spec
			if err := json.Unmarshal(config.EngineSpec, &spec); err != nil {
				t.Fatal(err)
			}
			if spec.GroupReplication.CloneDonor != nil && spec.GroupReplication.CloneDonor.Name == old.Name {
				t.Fatal("published absent clone donor")
			}
			st := b.native[target.Name]
			st.MemberState = "OFFLINE"
			b.native[target.Name] = st
			// Select a donor beyond replacement entry; the stale former primary
			// is still ONLINE at its endpoint but must not get a clone receipt.
			target.Clone = nil
			_, err = p.reconcileFormation(t.Context(), rc, s)
			if err != nil {
				t.Fatal(err)
			}
			if target.Clone != nil && target.Clone.Donor.Name == old.Name {
				t.Fatal("recorded clone request from absent donor")
			}
			target.Clone = &myspec.CloneRequest{Receipt: "already-pinned", Donor: myspec.Peer{Name: old.Name, Host: old.Name, Port: 3306}, Version: target.Version}
			if _, err := p.reconcileFormation(t.Context(), rc, s); !errors.Is(err, engine.ErrUnavailable) {
				t.Fatalf("executed clone with absent pinned donor: %v", err)
			}
			if b.clones[target.Name] == old.Name {
				t.Fatal("absent pinned donor received a clone RPC")
			}
		})
	}
}

func TestPXCCertificationRejectsAbsentRuntimeWithoutStatus(t *testing.T) {
	for _, caller := range []string{"sync", "incremental", "cached", "fresh"} {
		t.Run(caller, func(t *testing.T) {
			p, rc, b := setupPXC(t)
			converge(t, p, rc, b)
			ctx := engine.WithObservationPass(t.Context())
			s, _ := load(rc.Cluster)
			if caller == "cached" {
				if err := checkPXCQuorumGTIDs(ctx, rc, s); err != nil {
					t.Fatal(err)
				}
			}
			before := s.LastGTIDSafeAt
			for _, m := range s.data()[:2] {
				delete(b.services, m.Name)
				if caller == "sync" {
					// Loss during an owned offline interval must not cause
					// runtime recreation before this continuity check.
					m.Offline = true
				}
			}
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			rc.Backend = missingRuntimeInventory{b}
			rc.Clock = trafficRenewalClock{at: now(rc).Add(time.Second)}
			var nativeCalls atomic.Int32
			previous := b.action
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if r.URL.Path == "/v1/mysql/galera-status" {
					nativeCalls.Add(1)
				}
				return previous != nil && previous(w, r, name)
			}
			switch caller {
			case "sync":
				if _, err := p.Sync(ctx, rc); err != nil {
					t.Fatal(err)
				}
			case "incremental":
				backup := &domain.Backup{Namespace: rc.Cluster.Namespace, Cluster: rc.Cluster.Name, Name: "absent-continuity", Type: "incremental", Phase: domain.PhasePending}
				if err := rc.Store.CreateBackup(ctx, backup); err != nil {
					t.Fatal(err)
				}
				op := &domain.Operation{Payload: json.RawMessage(`{"backup":"absent-continuity"}`)}
				if _, err := p.runBackup(ctx, rc, op, backupCheckpoint{Step: "poll", Member: s.data()[2].Name}); err == nil {
					t.Fatal("incremental certified absent stale votes")
				}
			default:
				probe := ctx
				if caller == "fresh" {
					probe = freshMySQLReads(probe)
				}
				err := checkPXCQuorumGTIDs(probe, rc, s)
				if caller == "cached" {
					// Same-pass read-only comparisons share the pass's identity
					// proof: they may re-derive its already certified instant,
					// never advance it (asserted below). A fresh actor in this
					// pass and the next pass both see the deletion.
					if err := checkPXCQuorumGTIDs(freshMySQLReads(ctx), rc, s); err == nil {
						t.Fatal("fresh actor certified absent stale votes")
					}
					if err := checkPXCQuorumGTIDs(engine.WithObservationPass(t.Context()), rc, s); err == nil {
						t.Fatal("next pass certified absent stale votes")
					}
				} else if err == nil {
					t.Fatal("certified absent stale votes")
				}
			}
			if nativeCalls.Load() == 0 {
				t.Fatal("test did not reach the certification sampler")
			}
			current, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			if err := loadGTIDJournal(ctx, rc, current); err != nil {
				t.Fatal(err)
			}
			if !current.LastGTIDSafeAt.Equal(before) {
				t.Fatal("absent stale Galera replies advanced durable continuity without Status")
			}
		})
	}
}

// A pass shares one identity proof per member. Galera votes sampled after a
// mid-pass deletion, under that earlier proof, must not certify any boundary
// past the proof.
func TestPXCMidPassDeletionCannotAdvancePastIdentityProof(t *testing.T) {
	p, rc, b := setupPXC(t)
	converge(t, p, rc, b)
	rc.Backend = missingRuntimeInventory{b}
	ctx := engine.WithObservationPass(t.Context())
	s, _ := load(rc.Cluster)
	proved := now(rc).Add(time.Second)
	rc.Clock = trafficRenewalClock{at: proved}
	var galeraDown atomic.Bool
	var nativeCalls atomic.Int32
	galeraDown.Store(true)
	previous := b.action
	b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
		if r.URL.Path == "/v1/mysql/galera-status" {
			if galeraDown.Load() {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return true
			}
			nativeCalls.Add(1)
		}
		return previous != nil && previous(w, r, name)
	}
	// Identity proofs succeed and stay in the pass; no Galera vote does.
	if err := checkPXCQuorumGTIDs(ctx, rc, s); err == nil {
		t.Fatal("certified without Galera votes")
	}
	for _, m := range s.data()[:2] {
		delete(b.services, m.Name) // Logical Galera endpoints remain positive.
	}
	galeraDown.Store(false)
	rc.Clock = trafficRenewalClock{at: proved.Add(time.Minute)}
	_ = checkPXCQuorumGTIDs(ctx, rc, s)
	if nativeCalls.Load() == 0 {
		t.Fatal("second comparison did not resample Galera after the deletion")
	}
	current, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := loadGTIDJournal(ctx, rc, current); err != nil {
		t.Fatal(err)
	}
	if current.LastGTIDSafeAt.After(proved) {
		t.Fatalf("continuity advanced to %s past the identity proof at %s", current.LastGTIDSafeAt, proved)
	}
	if err := checkPXCQuorumGTIDs(freshMySQLReads(ctx), rc, s); err == nil {
		t.Fatal("fresh actor certified absent stale votes")
	}
	if err := checkPXCQuorumGTIDs(engine.WithObservationPass(t.Context()), rc, s); err == nil {
		t.Fatal("next pass certified absent stale votes")
	}
}

type countingIdentityBackend struct {
	*fakeBackend
	lookups *atomic.Int32
	err     error
}

func (b countingIdentityBackend) GetServiceByID(ctx context.Context, name, id string) (*infra.Service, error) {
	b.lookups.Add(1)
	if b.err != nil {
		return nil, b.err
	}
	return b.fakeBackend.GetService(ctx, name)
}

// Repeated read-only comparisons on an identity-lookup backend share one proof
// per member and pass; a failing lookup is retried at most once and stays
// fail-closed. Fresh actors still read their own proof.
func TestPXCIdentityProofsBoundedPerPass(t *testing.T) {
	for _, failing := range []bool{false, true} {
		t.Run(fmt.Sprintf("failing=%t", failing), func(t *testing.T) {
			p, rc, b := setupPXC(t)
			converge(t, p, rc, b)
			var lookups atomic.Int32
			backend := countingIdentityBackend{fakeBackend: b, lookups: &lookups}
			if failing {
				backend.err = errors.New("identity lookup unavailable")
			}
			rc.Backend = backend
			ctx := engine.WithObservationPass(t.Context())
			s, _ := load(rc.Cluster)
			data := int32(len(s.data()))
			// The fixture's Galera handler renders member config, which makes
			// its own fresh peer lookups; answer directly to count the sampler's.
			prior := b.action
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if r.URL.Path != "/v1/mysql/galera-status" {
					return prior != nil && prior(w, r, name)
				}
				st := b.native[name]
				_ = json.NewEncoder(w).Encode(myspec.GaleraStatusResponse{ClusterStatus: "Primary", LocalStateComment: "Synced", Ready: true, Connected: true, ClusterSize: int(data), StateUUID: "11111111-2222-3333-4444-555555555555", LastCommitted: 1000000, GTIDExecuted: st.GTIDExecuted, ServerUUID: st.ServerUUID})
				return true
			}
			for i := range 5 {
				if err := checkPXCQuorumGTIDs(ctx, rc, s); (err != nil) != failing {
					t.Fatalf("comparison %d: err=%v, want failure=%t", i, err, failing)
				}
			}
			want := data
			if failing {
				want = 2 * data
			}
			if got := lookups.Load(); got != want {
				t.Fatalf("identity lookups per pass = %d, want %d", got, want)
			}
			if err := checkPXCQuorumGTIDs(freshMySQLReads(ctx), rc, s); (err != nil) != failing {
				t.Fatalf("fresh comparison: err=%v, want failure=%t", err, failing)
			}
			if got := lookups.Load(); got != want+data {
				t.Fatalf("fresh actor identity lookups = %d, want %d", got-want, data)
			}
		})
	}
}

// Retirement, restart and rolling maintenance count survivors by native ONLINE
// state. A deleted runtime's still-answering endpoint must not be one of them.
func TestAbsentRuntimeIsNotRetirementSurvivor(t *testing.T) {
	for _, provider := range []string{"mysql", "pxc"} {
		t.Run(provider, func(t *testing.T) {
			p, rc, b := setup(t, "group")
			if provider == "pxc" {
				p, rc, b = setupPXC(t)
			}
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			old, absent := s.data()[2].Name, s.data()[1].Name
			if err := survivorsOnline(t.Context(), rc, s, old); err != nil {
				t.Fatalf("present survivors rejected: %v", err)
			}
			delete(b.services, absent) // Its logical endpoint still reports ONLINE.
			rc.Backend = missingRuntimeInventory{b}
			if err := survivorsOnline(t.Context(), rc, s, old); !errors.Is(err, engine.ErrUnavailable) {
				t.Fatalf("absent runtime counted as survivor: %v", err)
			}
		})
	}
}

// A proof of the persisted identity must not vouch for an unsaved replacement
// identity checked later in the same pass.
func TestPXCIdentityProofFollowsUnsavedServiceID(t *testing.T) {
	p, rc, b := setupPXC(t)
	converge(t, p, rc, b)
	ctx := engine.WithObservationPass(t.Context())
	s, _ := load(rc.Cluster)
	m := s.data()[0]
	if absent, _, err := mysqlRuntimeAbsent(ctx, rc, m); err != nil || absent {
		t.Fatalf("persisted identity not proven present: absent=%t err=%v", absent, err)
	}
	m.ServiceID = "replacement-runtime-id" // The platform still reports the old ID.
	if absent, _, err := mysqlRuntimeAbsent(ctx, rc, m); !errors.Is(err, infra.ErrConflict) {
		t.Fatalf("cached proof vouched for an unsaved identity: absent=%t err=%v", absent, err)
	}
}

// Full-outage reformation picks its bootstrap seed from every member's offline
// recovery reply. A deleted runtime's still-answering endpoint must block it.
func TestOfflineReformationRejectsAbsentRuntimeSeed(t *testing.T) {
	for _, topology := range []string{"group", "cluster"} {
		for _, absent := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/absent=%t", topology, absent), func(t *testing.T) {
				p, rc, b := setup(t, topology)
				if _, err := p.Sync(t.Context(), rc); err != nil {
					t.Fatal(err)
				}
				s, _ := load(rc.Cluster)
				s.Formation.State = "formed"
				s.Formation.Reformation = &reformation{State: "observing"}
				for _, m := range s.data() {
					m.Stage, m.Offline, m.ServerUUID = "deployed", true, sid
				}
				deployedRuntimeIdentities(s, b)
				if absent {
					delete(b.services, "demom0")
					rc.Backend = missingRuntimeInventory{b}
				}
				installAccessAgent(t, rc, func(w http.ResponseWriter, r *http.Request) {
					name := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
					if r.URL.Path == "/v1/status" {
						json.NewEncoder(w).Encode(agentapi.Status{ConfigVersion: s.find(name).ConfigVersion})
						return
					}
					if topology == "group" {
						json.NewEncoder(w).Encode(myspec.OfflineGTIDResponse{Stopped: true, ServerUUID: sid, GTIDExecuted: sid + ":1-9", DataIdentity: myspec.DataIdentity{Initialized: true}})
					} else {
						json.NewEncoder(w).Encode(myspec.WSRepRecoverResponse{UUID: sid, Seqno: 9, Stopped: true})
					}
				})
				if _, err := p.reconcileFormation(t.Context(), rc, s); err != nil {
					t.Fatal(err)
				}
				r := s.Formation.Reformation
				if absent && (r.State != "observing" || !strings.Contains(r.Blocked, "demom0")) {
					t.Fatalf("absent runtime offered a bootstrap seed: %+v", s.Formation)
				}
				if !absent && r.State != "bootstrapping" {
					t.Fatalf("present runtimes did not reform: %+v", s.Formation)
				}
			})
		}
	}
}

// A seed's identity is proven when it is selected. If its runtime is deleted
// afterwards while the stale endpoint still answers, it must neither receive
// the bootstrap nor be recorded as the formed primary.
func TestReformationSeedDeletedAfterSelectionIsNotBootstrapped(t *testing.T) {
	for _, topology := range []string{"group", "cluster"} {
		for _, phase := range []string{"bootstrap", "formed"} {
			for _, deleted := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/deleted=%t", topology, phase, deleted), func(t *testing.T) {
					p, rc, b := setup(t, topology)
					if _, err := p.Sync(t.Context(), rc); err != nil {
						t.Fatal(err)
					}
					s, _ := load(rc.Cluster)
					s.Formation.State = "formed"
					s.Formation.Reformation = &reformation{State: "observing"}
					for _, m := range s.data() {
						m.Stage, m.Offline, m.ServerUUID = "deployed", true, sid
					}
					deployedRuntimeIdentities(s, b)
					var epoch atomic.Uint64
					var bootstraps atomic.Int32
					installAccessAgent(t, rc, func(w http.ResponseWriter, r *http.Request) {
						switch r.URL.Path {
						case "/v1/status":
							json.NewEncoder(w).Encode(agentapi.Status{ConfigVersion: 1 << 30})
						case "/v1/mysql/" + myspec.ActionOfflineGTID:
							json.NewEncoder(w).Encode(myspec.OfflineGTIDResponse{Stopped: true, ServerUUID: sid, GTIDExecuted: sid + ":1-9", DataIdentity: myspec.DataIdentity{Initialized: true}})
						case "/v1/mysql/" + myspec.ActionWSRepRecover:
							json.NewEncoder(w).Encode(myspec.WSRepRecoverResponse{UUID: sid, Seqno: 9, Stopped: true})
						case "/v1/mysql/" + myspec.ActionBootstrap, "/v1/mysql/" + myspec.ActionGaleraBootstrap:
							bootstraps.Add(1)
							json.NewEncoder(w).Encode(struct{}{})
						case "/v1/mysql/" + myspec.ActionStatus:
							status := myspec.StatusResponse{MemberState: "OFFLINE", MemberRole: "SECONDARY", ReadOnly: true, SuperReadOnly: true}
							if phase == "formed" {
								// The stale endpoint reports the new epoch's primary.
								status = myspec.StatusResponse{MemberState: "ONLINE", MemberRole: "PRIMARY", ServerUUID: sid, DataIdentity: myspec.DataIdentity{Initialized: true, FormationEpoch: epoch.Load()}}
							}
							json.NewEncoder(w).Encode(status)
						case "/v1/mysql/" + myspec.ActionGaleraStatus:
							formed := phase == "formed"
							json.NewEncoder(w).Encode(myspec.GaleraStatusResponse{ClusterSize: 1, ClusterStatus: "Primary", LocalStateComment: "Synced", Ready: formed, Connected: formed})
						default:
							http.Error(w, "unexpected "+r.URL.Path, http.StatusNotFound)
						}
					})
					if _, err := p.reconcileFormation(t.Context(), rc, s); err != nil {
						t.Fatal(err)
					}
					f := &s.Formation
					seed := s.find(f.Seed)
					if f.Reformation.State != "bootstrapping" || seed == nil || bootstraps.Load() != 0 {
						t.Fatalf("present runtimes did not select a seed: %+v", *f)
					}
					epoch.Store(f.FormationEpoch)
					if deleted {
						delete(b.services, seed.Name)
						rc.Backend = missingRuntimeInventory{b}
					}
					_, err := p.reconcileFormation(t.Context(), rc, s)
					if deleted {
						if !errors.Is(err, engine.ErrUnavailable) || bootstraps.Load() != 0 || f.State != "bootstrapping" || f.Reformation.State != "bootstrapping" || seed.Stage == "joined" {
							t.Fatalf("deleted seed runtime was acted on: bootstraps=%d err=%v formation=%+v", bootstraps.Load(), err, *f)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					if phase == "bootstrap" && bootstraps.Load() != 1 {
						t.Fatalf("present seed was not bootstrapped: bootstraps=%d formation=%+v", bootstraps.Load(), *f)
					}
					if phase == "formed" && (f.State != "formed" || f.Reformation.State != "formed" || bootstraps.Load() != 0) {
						t.Fatalf("present seed did not form: bootstraps=%d formation=%+v", bootstraps.Load(), *f)
					}
				})
			}
		}
	}
}

type replacementIdentityBackend struct {
	*fakeBackend
	member string
	err    error
}

func (b replacementIdentityBackend) GetServiceByID(ctx context.Context, name, id string) (*infra.Service, error) {
	if name == b.member {
		return nil, b.err
	}
	return b.fakeBackend.GetService(ctx, name)
}

func TestPXCReplacementPreflightFencesRuntimeIdentities(t *testing.T) {
	for _, scenario := range []string{"absent-target", "unavailable-peer", "absent-peer-stale-endpoint", "target-identity-error", "peer-identity-error", "confirmed-loss-target-identity-error"} {
		t.Run(scenario, func(t *testing.T) {
			p, rc, b := setupPXC(t)
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			target, peer := s.data()[0], s.data()[1]
			target.ConfirmedVolumeLost = scenario == "confirmed-loss-target-identity-error"
			s.Formation.Seed = target.Name
			identity := replacementIdentityBackend{fakeBackend: b, member: target.Name}
			if strings.HasPrefix(scenario, "peer-") || scenario == "absent-peer-stale-endpoint" {
				identity.member = peer.Name
				st := b.native[target.Name]
				st.GaleraEvicted = true
				b.native[target.Name] = st
			}
			if strings.HasSuffix(scenario, "identity-error") {
				identity.err = errors.New("identity lookup unavailable")
			}
			rc.Backend = identity
			prior := b.action
			targetCalls := 0
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if r.URL.Path == "/v1/mysql/"+myspec.ActionGaleraStatus {
					_ = json.NewEncoder(w).Encode(myspec.GaleraStatusResponse{ClusterSize: len(s.data()), ClusterStatus: "Primary", LocalStateComment: "Synced", Ready: true, Connected: true})
					return true
				}
				if name == target.Name && r.URL.Path == "/v1/mysql/"+myspec.ActionStatus {
					targetCalls++
					if identity.member == target.Name {
						http.Error(w, "runtime unavailable", http.StatusServiceUnavailable)
						return true
					}
				}
				if scenario == "unavailable-peer" && name == peer.Name && r.URL.Path == "/v1/mysql/"+myspec.ActionStatus {
					http.Error(w, "peer unavailable", http.StatusServiceUnavailable)
					return true
				}
				return prior != nil && prior(w, r, name)
			}
			err = preflightGaleraEvictionReplacement(t.Context(), rc, s, target)
			if scenario == "absent-target" || target.ConfirmedVolumeLost {
				if err != nil || s.Formation.Seed == target.Name || s.Formation.Seed == "" || targetCalls != 0 {
					t.Fatalf("absent target not admitted with present donor: seed=%s calls=%d err=%v", s.Formation.Seed, targetCalls, err)
				}
			} else if !errors.Is(err, engine.ErrUnavailable) || s.Formation.Seed != target.Name {
				t.Fatalf("unproven participant admitted or donor changed: seed=%s err=%v", s.Formation.Seed, err)
			}
		})
	}
}
