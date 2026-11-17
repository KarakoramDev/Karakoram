// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

func TestPXCEvictedMembersAllowQueuedReplacement(t *testing.T) {
	for _, typed := range []bool{true, false} {
		name := "typed eviction"
		if !typed {
			name = "legacy agent retains refusal"
		}
		t.Run(name, func(t *testing.T) {
			p, rc, b := setupPXC(t)
			converge(t, p, rc, b)
			s, _ := load(rc.Cluster)
			evicted := map[string]bool{s.data()[0].Name: true, s.data()[1].Name: true}
			survivor := s.data()[2].Name
			b.leader = survivor
			for member := range evicted {
				st := b.native[member]
				st.MemberState, st.MemberRole, st.GaleraEvicted = "Inconsistent", "", typed
				b.native[member] = st
			}
			st := b.native[survivor]
			st.MemberRole = "PRIMARY"
			b.native[survivor] = st
			starts := 0
			prior := b.action
			b.action = func(w http.ResponseWriter, r *http.Request, member string) bool {
				if evicted[member] && r.URL.Path == "/v1/processes/mysqld/start" {
					starts++
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusBadRequest)
					_ = json.NewEncoder(w).Encode(agentapi.ErrorResponse{Error: "galera state reset outside an unfinished join"})
					return true
				}
				return prior != nil && prior(w, r, member)
			}
			target := s.data()[0].Name
			payload, _ := json.Marshal(map[string]string{"member": target})
			op := &domain.Operation{ID: "replace-evicted", Namespace: rc.Cluster.Namespace, Cluster: rc.Cluster.Name, Kind: domain.OperationReplaceMember, Phase: domain.PhasePending, Actor: "api", Payload: payload}
			db := rc.Store.(*store.Store)
			if err := db.EnqueueOperation(t.Context(), op); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				_, err := p.Sync(t.Context(), rc)
				if !typed {
					if err == nil || !strings.Contains(err.Error(), "galera state reset outside an unfinished join") {
						t.Fatalf("legacy refusal changed: %v", err)
					}
					pending, e := db.GetOperation(t.Context(), op.ID)
					if e != nil || pending.Phase != domain.PhasePending {
						t.Fatalf("legacy operation changed: %+v %v", pending, e)
					}
					continue
				}
				if err != nil {
					t.Fatalf("eviction poisoned Sync: %v", err)
				}
			}
			if !typed {
				if starts == 0 {
					t.Fatal("legacy start no longer attempted")
				}
				return
			}
			if starts != 0 {
				t.Fatal("evicted member was started")
			}
			status, err := p.Status(t.Context(), rc)
			if err != nil {
				t.Fatal(err)
			}
			if status.Phase != domain.PhaseDegraded {
				t.Fatalf("phase=%s", status.Phase)
			}
			for member := range evicted {
				if !strings.Contains(status.Message, member+" evicted by Galera") || !strings.Contains(status.Message, "replace-member") {
					t.Fatalf("missing eviction remedy: %q", status.Message)
				}
				for _, observed := range status.Members {
					if observed.Name == member && (observed.Health || observed.State != "EVICTED") {
						t.Fatalf("evicted member counted healthy: %+v", observed)
					}
				}
			}
			allowed, err := p.CanClaimOperation(rc.Cluster)
			if err != nil || !allowed {
				reason, _ := p.OperationClaimWaitReason(rc.Cluster)
				t.Fatalf("replacement not claimable: %v %v %s", allowed, err, reason)
			}
			claimed, err := db.ClaimOperation(t.Context(), rc.Cluster.Ref())
			if err != nil || claimed.ID != op.ID {
				t.Fatalf("queued replacement not claimed: %+v %v", claimed, err)
			}
			if _, err := p.RunOperation(t.Context(), rc, claimed); err == nil || !strings.Contains(err.Error(), "also evicted by Galera") || !strings.Contains(err.Error(), "restore into a new cluster") {
				t.Fatalf("multiple evictions did not give the supported recovery: %v", err)
			}
			s, _ = load(rc.Cluster)
			if s.Replacement != nil || len(s.data()) != 3 {
				t.Fatal("allocated a joiner whose final-membership certificate cannot complete")
			}
			if starts != 0 {
				t.Fatal("replacement started evicted predecessor")
			}
		})
	}
}

func TestEvictedStatusCannotBeOnlineOrWriter(t *testing.T) {
	for _, state := range []string{"ONLINE", "Synced"} {
		st := myspec.StatusResponse{MemberState: state, MemberRole: "PRIMARY", GaleraEvicted: true}
		if st.Online(true) || st.Online(false) || st.WriterEligible(true) || st.WriterEligible(false) {
			t.Fatal("evicted status admitted as native candidate")
		}
	}
}

func TestPXCSingleEvictedMemberReplacementCompletes(t *testing.T) {
	for _, primaryAvailable := range []bool{true, false} {
		name := "surviving Primary"
		if !primaryAvailable {
			name = "no Primary must wait"
		}
		t.Run(name, func(t *testing.T) {
			p, rc, b := setupPXC(t)
			converge(t, p, rc, b)
			s, _ := load(rc.Cluster)
			old := s.Formation.Seed
			original := b.native[old]
			eviction := original
			eviction.MemberState, eviction.MemberRole, eviction.GaleraEvicted = "Inconsistent", "", true
			survivor := s.data()[1].Name
			b.leader = survivor
			other := b.native[survivor]
			other.MemberRole = "PRIMARY"
			b.native[survivor] = other
			b.native[old] = eviction
			prior := b.action
			b.action = func(w http.ResponseWriter, r *http.Request, member string) bool {
				// Configuration application cannot resurrect an evicted process.
				b.native[old] = eviction
				if member == old && r.URL.Path == "/v1/processes/mysqld/start" {
					t.Error("evicted predecessor was started")
					http.Error(w, "galera state reset outside an unfinished join", http.StatusBadRequest)
					return true
				}
				if !primaryAvailable && r.URL.Path == "/v1/mysql/galera-status" && member != old {
					_ = json.NewEncoder(w).Encode(myspec.GaleraStatusResponse{ClusterStatus: "non-Primary", LocalStateComment: "Synced", Ready: false, Connected: true})
					return true
				}
				return prior != nil && prior(w, r, member)
			}
			payload, _ := json.Marshal(map[string]string{"member": old})
			op := &domain.Operation{ID: "replace-single-evicted", Namespace: rc.Cluster.Namespace, Cluster: rc.Cluster.Name, Kind: domain.OperationReplaceMember, Phase: domain.PhasePending, Actor: "api", Payload: payload}
			db := rc.Store.(*store.Store)
			if err := db.EnqueueOperation(t.Context(), op); err != nil {
				t.Fatal(err)
			}
			if _, err := p.Sync(t.Context(), rc); err != nil {
				t.Fatal(err)
			}
			if allowed, err := p.CanClaimOperation(rc.Cluster); err != nil || !allowed {
				t.Fatalf("single eviction blocks claiming: %v %v", allowed, err)
			}
			claimed, err := db.ClaimOperation(t.Context(), rc.Cluster.Ref())
			if err != nil {
				t.Fatal(err)
			}
			if !primaryAvailable {
				_, err := p.RunOperation(t.Context(), rc, claimed)
				if err == nil || !strings.Contains(err.Error(), "must be Synced in the Primary component") {
					t.Fatalf("unproven donor admitted: %v", err)
				}
				s, _ = load(rc.Cluster)
				if s.Replacement != nil || len(s.data()) != 3 {
					t.Fatal("replacement allocated without a proven Primary")
				}
				return
			}
			joined := ""
			donorObserved := false
			for tick := range 240 {
				p = New(Options{Provider: "pxc"})
				result, err := p.RunOperation(t.Context(), rc, claimed)
				if err != nil {
					t.Fatalf("operation tick %d: %v", tick, err)
				}
				claimed.Checkpoint = result.Checkpoint
				s, _ = load(rc.Cluster)
				if s.Replacement != nil {
					joined = s.Replacement.New
					if s.Formation.Seed == old {
						t.Fatal("evicted formation seed remains SST donor")
					}
					if donor := s.find(joined).GaleraSSTDonor; donor != "" {
						if donor == old || b.native[donor].MemberState != "ONLINE" {
							t.Fatalf("SST donor was not a live Synced survivor: %s", donor)
						}
						donorObserved = true
					}
					if allowed, err := p.CanClaimOperation(rc.Cluster); err != nil || allowed {
						t.Fatalf("replacement lost exclusive ownership: %v %v", allowed, err)
					}
					if reason, err := p.OperationClaimWaitReason(rc.Cluster); err != nil || reason == "" {
						t.Fatalf("pending operations lack a replacement wait reason: %q %v", reason, err)
					}
				}
				if result.Done {
					break
				}
				if _, err := p.Sync(t.Context(), rc); err != nil {
					t.Fatalf("replacement Sync tick %d: %v", tick, err)
				}
				b.apply(t, p, rc)
				b.native[old] = eviction
				if tick == 239 {
					t.Fatalf("single eviction replacement stalled: %+v", s.Replacement)
				}
			}
			converge(t, p, rc, b)
			s, _ = load(rc.Cluster)
			if s.find(old) != nil || b.services[old] != nil || b.services[old+"v"] != nil || joined == "" || s.find(joined) == nil || len(s.data()) != 3 {
				t.Fatal("replacement did not retire predecessor and converge to three members")
			}
			if !donorObserved {
				t.Fatal("replacement never pinned SST to a Synced survivor")
			}
			status, err := p.Status(t.Context(), rc)
			if err != nil || status.Phase != domain.PhaseReady {
				t.Fatalf("repaired cluster not Ready: %+v %v", status, err)
			}
			for _, member := range status.Members {
				if member.Set == "mysql" && !member.Health {
					t.Fatalf("replacement finished without three healthy Synced data members: %+v", member)
				}
			}
		})
	}
}
