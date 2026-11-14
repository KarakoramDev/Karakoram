// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package supabase

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/supabase/sbspec"
)

func TestSupabaseEncryptionVersion(t *testing.T) {
	p := &Provider{}
	for _, version := range []string{"16.15.1", "17.11.1", "18.6.1"} {
		err := p.ValidateEncryption(domain.ClusterSpec{Version: version, Encryption: &domain.EncryptionSpec{}})
		if strings.HasPrefix(version, "17.") {
			if err != nil {
				t.Fatal(err)
			}
		} else {
			var field *engine.ValidationError
			if !errors.As(err, &field) || field.Field != "spec.encryption" || !strings.Contains(err.Error(), version) {
				t.Fatalf("missing encryption version rejection: %v", err)
			}
			err = p.Validate(t.Context(), nil, &domain.Cluster{Spec: domain.ClusterSpec{Version: version, Encryption: &domain.EncryptionSpec{}}})
			if !errors.As(err, &field) || field.Field != "spec.encryption" {
				t.Fatalf("ordinary validation lost the encryption field: %v", err)
			}
		}
	}
}

func TestSupabaseEncryptionMajorUpgradeGate(t *testing.T) {
	p := &Provider{}
	old := &domain.Cluster{Spec: domain.ClusterSpec{Version: "17.11.1", Encryption: &domain.EncryptionSpec{}}}
	next := *old
	next.Spec.Version = "18.6.1"
	err := p.Validate(t.Context(), old, &next)
	var field *engine.ValidationError
	const message = "major-version upgrade of encrypted clusters is not supported in this release; restore a logical copy into a new encrypted cluster"
	if !errors.As(err, &field) || field.Field != "spec.version" || field.Message != message {
		t.Fatalf("wrapper version catalog obscured the encrypted upgrade gate: %v", err)
	}
}

var _ engine.EncryptionCapable = (*Provider)(nil)
var _ engine.EncryptionRotator = (*Provider)(nil)

func TestStatelessComponentsDoNotReceiveEncryption(t *testing.T) {
	p, rc, _ := setupProvider(t)
	convergeProvider(t, p, rc)
	rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
	rc.Encryption = unavailableStatelessEncryptionSource{}
	s, err := loadState(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range s.Members {
		cached, err := p.MemberConfig(t.Context(), rc, member.Name)
		if err != nil {
			t.Fatal(err)
		}
		var sp sbspec.Spec
		if err := json.Unmarshal(cached.EngineSpec, &sp); err != nil {
			t.Fatal(err)
		}
		if err := p.publishConfig(t.Context(), rc, member, sp); err != nil {
			t.Fatal(err)
		}
		config, err := p.MemberConfig(t.Context(), rc, member.Name)
		if err != nil || config.Encryption != nil {
			t.Fatalf("stateless encryption configuration: %+v %v", config.Encryption, err)
		}
		// Older cached configs must not carry a stale database unlock gate.
		config.Encryption = &agentapi.EncryptionConfig{Active: "old-entry"}
		raw, err := json.Marshal(config)
		if err != nil {
			t.Fatal(err)
		}
		if err := rc.Secrets.SetClusterSecret(t.Context(), rc.Cluster.Ref(), "supabase/config/"+member.Name, raw); err != nil {
			t.Fatal(err)
		}
		config, err = p.MemberConfig(t.Context(), rc, member.Name)
		if err != nil || config.Encryption != nil {
			t.Fatalf("cached stateless config retained encryption: %+v %v", config.Encryption, err)
		}
	}
}

func TestEncryptionVersionSupportMatchesValidation(t *testing.T) {
	p := &Provider{}
	for _, version := range []string{"", "16.15.1", "17.11.1", "18.6.1"} {
		valid := p.ValidateEncryption(domain.ClusterSpec{Version: version, Encryption: &domain.EncryptionSpec{}}) == nil
		if p.SupportsEncryption(version) != valid {
			t.Fatalf("catalog and validation disagree for %q", version)
		}
	}
}

type unavailableStatelessEncryptionSource struct{}

func (unavailableStatelessEncryptionSource) MemberEncryption(context.Context, *domain.Cluster) (*agentapi.EncryptionConfig, error) {
	return nil, engine.ErrUnavailable
}
