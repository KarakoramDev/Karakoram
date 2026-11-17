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
					calls[name]++
					_, _ = w.Write([]byte("{}"))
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
							_, _ = w.Write([]byte("{}"))
						}
						return true
					}
					if rotated && r.URL.Path == "/v1/mysql/"+myspec.ActionGaleraStatus {
						_ = json.NewEncoder(w).Encode(myspec.GaleraStatusResponse{ClusterSize: 1, ClusterStatus: "Primary", LocalStateComment: "Synced", Ready: true, Connected: true})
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
