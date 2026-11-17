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

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

func TestEncryptionSupportedVersions(t *testing.T) {
	for _, provider := range []string{"mysql", "pxc"} {
		p := New(Options{Provider: provider})
		for _, version := range []string{"8.0.46-37", "8.0.46-38.1", "8.4.11-11", "8.4.11-11.1", "8.4.11-12.1"} {
			spec := domain.ClusterSpec{Version: version}
			if err := p.ValidateEncryption(spec); err != nil {
				t.Fatal("unencrypted version rejected", err)
			}
			spec.Encryption = &domain.EncryptionSpec{Mode: "manual"}
			err := p.ValidateEncryption(spec)
			if p.SupportsEncryption(version) != strings.HasPrefix(version, "8.4.") {
				t.Fatalf("incorrect encryption support for %s", version)
			}
			if strings.HasPrefix(version, "8.4.") {
				if err != nil {
					t.Fatal(err)
				}
				continue
			}
			var validation *engine.ValidationError
			if !errors.As(err, &validation) || validation.Field != "spec.encryption" || !strings.Contains(validation.Message, version) {
				t.Fatalf("missing version-specific field error: %v", err)
			}
		}
	}
}

type memberEncryptionSource struct{ config *agentapi.EncryptionConfig }

func (s memberEncryptionSource) MemberEncryption(context.Context, *domain.Cluster) (*agentapi.EncryptionConfig, error) {
	return s.config, nil
}

func TestOnlyDataMembersReceiveEncryptionConfiguration(t *testing.T) {
	for _, topology := range []string{"single", "group", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			var p *Core
			var rc *engine.Context
			var b *fakeBackend
			if topology == "cluster" {
				p, rc, b = setupPXC(t)
			} else {
				p, rc, b = setup(t, topology)
			}
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			public := &agentapi.EncryptionConfig{Mode: "manual", Active: "cluster-1", ClusterUID: "cluster"}
			rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{Mode: "manual"}
			rc.Encryption = memberEncryptionSource{config: public}
			for _, member := range s.Members {
				cfg, err := p.MemberConfig(t.Context(), rc, member.Name)
				if err != nil {
					t.Fatal(err)
				}
				var spec myspec.Spec
				if err := json.Unmarshal(cfg.EngineSpec, &spec); err != nil {
					t.Fatal(err)
				}
				if member.Role == "data" {
					if cfg.Encryption != public || !spec.Encrypted {
						t.Fatalf("data member %s missing encryption configuration", member.Name)
					}
				} else if cfg.Encryption != nil || spec.Encrypted {
					t.Fatalf("auxiliary member %s received database encryption", member.Name)
				}
			}
			rc.Encryption = nil
			for _, member := range s.Members {
				cfg, err := p.MemberConfig(t.Context(), rc, member.Name)
				if member.Role == "data" {
					if err == nil {
						t.Fatalf("data member %s accepted without encryption source", member.Name)
					}
				} else if err != nil || cfg.Encryption != nil {
					t.Fatalf("proxy %s depends on encryption source: %+v %v", member.Name, cfg.Encryption, err)
				}
			}
		})
	}
}

func TestRotateEncryptionKeysVisitsEveryDataMember(t *testing.T) {
	for _, topology := range []string{"single", "group", "cluster"} {
		t.Run(topology, func(t *testing.T) {
			var p *Core
			var rc *engine.Context
			var b *fakeBackend
			if topology == "cluster" {
				p, rc, b = setupPXC(t)
			} else {
				p, rc, b = setup(t, topology)
			}
			converge(t, p, rc, b)
			s, err := load(rc.Cluster)
			if err != nil {
				t.Fatal(err)
			}
			calls := make(map[string]int)
			old := b.action
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if r.URL.Path == "/v1/mysql/"+myspec.ActionRotateEncryption {
					var request myspec.EncryptionRotationRequest
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Fatal(err)
					}
					if request.BarrierGTID == "" {
						calls[name]++
					}
					_ = json.NewEncoder(w).Encode(myspec.EncryptionRotationResponse{ServerUUID: request.ExpectedServerUUID, InnoDBRotated: request.RotateInnoDB, GTIDExecuted: "group:1-9"})
					return true
				}
				return old != nil && old(w, r, name)
			}
			if err := p.RotateEngineKeys(t.Context(), rc); err != nil || len(calls) != 0 {
				t.Fatal("unencrypted rotation changed engine keys", err)
			}
			rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{Mode: "manual"}
			rc.Encryption = memberEncryptionSource{config: &agentapi.EncryptionConfig{Mode: "manual", Active: "cluster-1", ClusterUID: "cluster"}}
			for range 2 {
				if err := p.RotateEngineKeys(t.Context(), rc); err != nil {
					t.Fatal(err)
				}
			}
			for _, member := range s.Members {
				want := 0
				if member.Role == "data" {
					want = 2
				}
				if calls[member.Name] != want {
					t.Fatalf("member %s got %d rotation calls, want %d", member.Name, calls[member.Name], want)
				}
			}
		})
	}
}

func TestRotationRejectsLostMembershipAndPreservesNativeFailure(t *testing.T) {
	for _, topology := range []string{"group", "cluster"} {
		for _, nativeFailure := range []bool{false, true} {
			t.Run(topology+fmt.Sprint(nativeFailure), func(t *testing.T) {
				var p *Core
				var rc *engine.Context
				var b *fakeBackend
				if topology == "cluster" {
					p, rc, b = setupPXC(t)
				} else {
					p, rc, b = setup(t, topology)
				}
				converge(t, p, rc, b)
				rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{Mode: "automatic"}
				old := b.action
				rotated := false
				b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
					if r.URL.Path == "/v1/mysql/"+myspec.ActionRotateEncryption {
						rotated = true
						if nativeFailure {
							w.Header().Set("Content-Type", "application/json")
							w.WriteHeader(http.StatusConflict)
							_ = json.NewEncoder(w).Encode(agentapi.ErrorResponse{Error: "ALTER INSTANCE ROTATE BINLOG MASTER KEY: Error 3785: failed to decrypt the file password"})
						} else {
							var request myspec.EncryptionRotationRequest
							_ = json.NewDecoder(r.Body).Decode(&request)
							_ = json.NewEncoder(w).Encode(myspec.EncryptionRotationResponse{ServerUUID: request.ExpectedServerUUID, InnoDBRotated: request.RotateInnoDB, GTIDExecuted: "group:1-9"})
						}
						return true
					}
					if r.URL.Path == "/v1/mysql/"+myspec.ActionGaleraStatus {
						size := rc.Cluster.Spec.Components.Engine.Replicas
						if rotated {
							size = 1
						}
						_ = json.NewEncoder(w).Encode(myspec.GaleraStatusResponse{ClusterSize: size, ClusterStatus: "Primary", LocalStateComment: "Synced", Ready: true, Connected: true})
						return true
					}
					if rotated && r.URL.Path == "/v1/mysql/"+myspec.ActionStatus {
						_ = json.NewEncoder(w).Encode(myspec.StatusResponse{MemberState: "ONLINE", GroupView: &myspec.GroupView{}})
						return true
					}
					return old != nil && old(w, r, name)
				}
				err := p.RotateEngineKeys(t.Context(), rc)
				want := "rotation verification on member"
				if nativeFailure {
					want = "Error 3785"
				}
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("wanted %q, got %v", want, err)
				}
			})
		}
	}
}

func TestRotationRequiresBarrierAndDesignatedExecutor(t *testing.T) {
	for _, failure := range []string{"delayed", "applier", "leadership", "missing-receipt"} {
		t.Run(failure, func(t *testing.T) {
			p, rc, b := setup(t, "group")
			converge(t, p, rc, b)
			rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{Mode: "automatic"}
			old := b.action
			executors, localRotations, barriers := 0, 0, 0
			b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
				if r.URL.Path != "/v1/mysql/"+myspec.ActionRotateEncryption {
					return old != nil && old(w, r, name)
				}
				var request myspec.EncryptionRotationRequest
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Fatal(err)
				}
				if request.ExpectedServerUUID == "" {
					t.Fatal("missing designated member identity")
				}
				if request.RotateInnoDB {
					executors++
				}
				message := ""
				if request.BarrierGTID != "" {
					barriers++
					if request.BarrierGTID != "group:1-9" {
						t.Fatal("incorrect primary barrier", request.BarrierGTID)
					}
					if barriers == 2 {
						if failure == "delayed" {
							message = "rotation GTID barrier timed out: member has not applied primary rotation"
						} else if failure == "applier" {
							message = "rotation applier worker error 1290: native applier failure"
						}
					}
				} else {
					localRotations++
					if failure == "leadership" && request.RotateInnoDB {
						message = "designated InnoDB executor is SECONDARY, not PRIMARY; rotation not executed"
					}
				}
				if message != "" {
					w.WriteHeader(http.StatusConflict)
					_ = json.NewEncoder(w).Encode(agentapi.ErrorResponse{Error: message})
				} else {
					_ = json.NewEncoder(w).Encode(myspec.EncryptionRotationResponse{ServerUUID: request.ExpectedServerUUID, InnoDBRotated: request.RotateInnoDB && failure != "missing-receipt", GTIDExecuted: "group:1-9"})
				}
				return true
			}
			err := p.RotateEngineKeys(t.Context(), rc)
			want := map[string]string{"delayed": "barrier timed out", "applier": "1290: native applier failure", "leadership": "not PRIMARY", "missing-receipt": "receipt mismatch"}[failure]
			if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "member") || executors != 1 {
				t.Fatalf("invalid rotation result: executors=%d err=%v", executors, err)
			}
			if failure == "leadership" || failure == "missing-receipt" {
				if localRotations != 1 || barriers != 0 {
					t.Fatalf("rotation continued after executor failure: local=%d barriers=%d", localRotations, barriers)
				}
			} else if localRotations != 3 || barriers != 2 {
				t.Fatalf("incorrect barrier verification: local=%d barriers=%d", localRotations, barriers)
			}
		})
	}
}

func TestRotationStopsAfterMemberReceiptFailure(t *testing.T) {
	p, rc, b := setup(t, "group")
	converge(t, p, rc, b)
	rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{Mode: "automatic"}
	calls, receipts := 0, 0
	old := b.action
	b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
		if r.URL.Path != "/v1/mysql/"+myspec.ActionRotateEncryption {
			return old != nil && old(w, r, name)
		}
		calls++
		var request myspec.EncryptionRotationRequest
		_ = json.NewDecoder(r.Body).Decode(&request)
		_ = json.NewEncoder(w).Encode(myspec.EncryptionRotationResponse{ServerUUID: request.ExpectedServerUUID, InnoDBRotated: request.RotateInnoDB, GTIDExecuted: "group:1-9"})
		return true
	}
	rc.RotationProgress = func(context.Context, string) error {
		receipts++
		return errors.New("checkpoint write failed")
	}
	err := p.RotateEngineKeys(t.Context(), rc)
	if err == nil || !strings.Contains(err.Error(), "receipt persistence failed") || calls != 1 || receipts != 1 {
		t.Fatalf("rotation continued after unpersisted receipt: calls=%d receipts=%d err=%v", calls, receipts, err)
	}
}

func TestRotationPreflightsEveryParticipantBeforeAnyRPC(t *testing.T) {
	for _, topology := range []string{"single", "group", "cluster"} {
		for _, failure := range []string{"absent", "identity-error", "evicted", "incomplete-membership"} {
			if topology == "single" && failure == "incomplete-membership" {
				continue
			}
			t.Run(topology+"/"+failure, func(t *testing.T) {
				var p *Core
				var rc *engine.Context
				var b *fakeBackend
				if topology == "cluster" {
					p, rc, b = setupPXC(t)
				} else {
					p, rc, b = setup(t, topology)
				}
				converge(t, p, rc, b)
				s, err := load(rc.Cluster)
				if err != nil {
					t.Fatal(err)
				}
				target := s.data()[len(s.data())-1]
				rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{Mode: "automatic"}
				if failure == "absent" || failure == "identity-error" {
					identity := replacementIdentityBackend{fakeBackend: b, member: target.Name}
					if failure == "identity-error" {
						identity.err = errors.New("identity lookup unavailable")
					}
					rc.Backend = identity
				}
				if failure == "evicted" {
					st := b.native[target.Name]
					st.GaleraEvicted = true
					b.native[target.Name] = st
				}
				before, _ := json.Marshal(rc.Cluster.Internal)
				calls, receipts := 0, 0
				rc.RotationProgress = func(context.Context, string) error {
					receipts++
					return nil
				}
				prior := b.action
				b.action = func(w http.ResponseWriter, r *http.Request, name string) bool {
					if r.URL.Path == "/v1/mysql/"+myspec.ActionRotateEncryption {
						calls++
						_ = json.NewEncoder(w).Encode(myspec.EncryptionRotationResponse{})
						return true
					}
					if failure == "incomplete-membership" && name == target.Name {
						if r.URL.Path == "/v1/mysql/"+myspec.ActionGaleraStatus {
							_ = json.NewEncoder(w).Encode(myspec.GaleraStatusResponse{ClusterSize: 1, ClusterStatus: "Primary", LocalStateComment: "Synced", Ready: true, Connected: true})
							return true
						}
						if r.URL.Path == "/v1/mysql/"+myspec.ActionStatus {
							st := b.native[name]
							st.GroupView = &myspec.GroupView{}
							_ = json.NewEncoder(w).Encode(st)
							return true
						}
					}
					if r.URL.Path == "/v1/mysql/"+myspec.ActionGaleraStatus {
						_ = json.NewEncoder(w).Encode(myspec.GaleraStatusResponse{ClusterSize: len(s.data()), ClusterStatus: "Primary", LocalStateComment: "Synced", Ready: true, Connected: true})
						return true
					}
					return prior != nil && prior(w, r, name)
				}
				err = p.RotateEngineKeys(t.Context(), rc)
				after, _ := json.Marshal(rc.Cluster.Internal)
				if err == nil || !strings.Contains(err.Error(), "rotation preflight on member "+target.Name) || calls != 0 || receipts != 0 || string(before) != string(after) {
					t.Fatalf("preflight allowed partial rotation: calls=%d receipts=%d stateChanged=%t err=%v", calls, receipts, string(before) != string(after), err)
				}
			})
		}
	}
}
