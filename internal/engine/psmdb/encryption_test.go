// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package psmdb

import (
	"errors"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
)

func TestEncryptionRefused(t *testing.T) {
	p := New(Options{})
	if err := p.ValidateEncryption(domain.ClusterSpec{Provider: "psmdb", Version: "8.0"}); err != nil {
		t.Fatal("unencrypted spec refused", err)
	}
	err := p.ValidateEncryption(domain.ClusterSpec{Provider: "psmdb", Version: "8.0", Encryption: &domain.EncryptionSpec{Mode: "automatic", KMS: "vault"}})
	var invalid *engine.ValidationError
	if !errors.As(err, &invalid) || invalid.Field != "spec.encryption" || !strings.Contains(err.Error(), "not yet supported for MongoDB") {
		t.Fatal("encrypted PSMDB not refused", err)
	}
	if _, ok := any(p).(engine.EncryptionVersionSupport); ok {
		t.Fatal("PSMDB must not advertise per-version encryption support")
	}
}

func TestValidateRefusesEncryption(t *testing.T) {
	p := New(Options{})
	spec := domain.ClusterSpec{Provider: "psmdb"}
	p.ApplyDefaults(&spec)
	old := &domain.Cluster{Name: "mongo", Spec: spec}
	if err := p.Validate(t.Context(), nil, old); err != nil {
		t.Fatal("unencrypted spec refused", err)
	}
	for _, name := range []string{"create", "update", "restore"} {
		t.Run(name, func(t *testing.T) {
			next := *old
			next.Spec.Encryption = &domain.EncryptionSpec{Mode: "manual", KMS: "vault"}
			var previous *domain.Cluster
			if name == "update" {
				previous = old
			}
			if name == "restore" {
				next.Spec.DataSource = &domain.DataSource{Cluster: "source", Backup: "backup"}
			}
			err := p.Validate(t.Context(), previous, &next)
			var invalid *engine.ValidationError
			if !errors.As(err, &invalid) || invalid.Field != "spec.encryption" || !strings.Contains(err.Error(), "not yet supported for MongoDB") {
				t.Fatal("encrypted PSMDB validation accepted", err)
			}
		})
	}
}

func TestNativeEncryptionEngineConfigGrandfathered(t *testing.T) {
	p := New(Options{})
	spec := domain.ClusterSpec{Provider: "psmdb"}
	p.ApplyDefaults(&spec)
	const native = "security:\n  enableEncryption: true\n  encryptionCipherMode: AES256-GCM\n  vault:\n    serverName: vault.example.com\n    tokenFile: /var/lib/vault-token\n"
	cluster := func(config string) *domain.Cluster {
		c := &domain.Cluster{Name: "mongo", Spec: spec}
		c.Spec.EngineConfig = config
		return c
	}
	refused := func(t *testing.T, err error) {
		t.Helper()
		var invalid *engine.ValidationError
		if !errors.As(err, &invalid) || invalid.Field != "spec.engineConfig" || !strings.Contains(err.Error(), "native MongoDB encryption") && !strings.Contains(err.Error(), "more than once") {
			t.Fatal("native encryption engineConfig accepted", err)
		}
	}
	t.Run("new cluster", func(t *testing.T) {
		for _, config := range []string{native, "security.enableEncryption: true", "security:\n  encryptionCipherMode: AES256-CBC", "security.vault.serverName: vault.example.com", "security.vault: {}", "security:\n  enableEncryption: false", native + "security.enableEncryption: false\n"} {
			refused(t, p.Validate(t.Context(), nil, cluster(config)))
			restore := cluster(config)
			restore.Spec.DataSource = &domain.DataSource{Cluster: "source", Backup: "backup"}
			refused(t, p.Validate(t.Context(), nil, restore))
		}
	})
	t.Run("existing cluster keeps its values", func(t *testing.T) {
		old := cluster(native)
		for _, config := range []string{
			native,
			native + "setParameter:\n  ttlMonitorSleepSecs: 30\n",
			"security.enableEncryption: true\nsecurity.encryptionCipherMode: AES256-GCM\nsecurity.vault:\n  serverName: vault.example.com\n  tokenFile: /var/lib/vault-token\n",
		} {
			next := cluster(config)
			next.Spec.Components.Engine.Resources.MaxRAM++
			if err := p.Validate(t.Context(), old, next); err != nil {
				t.Fatalf("unrelated edit of a grandfathered cluster refused: %q: %v", config, err)
			}
		}
		// Ambiguous legacy spellings stay accepted while engineConfig is unchanged.
		ambiguous := cluster(native + "security.enableEncryption: false\n")
		next := cluster(ambiguous.Spec.EngineConfig)
		next.Spec.Components.Engine.Resources.MaxRAM++
		if err := p.Validate(t.Context(), ambiguous, next); err != nil {
			t.Fatal("unrelated edit of an ambiguous grandfathered cluster refused", err)
		}
		refused(t, p.Validate(t.Context(), ambiguous, cluster(native)))
	})
	t.Run("edits that add, change or remove them", func(t *testing.T) {
		for _, edit := range []struct{ old, next string }{
			{"", "security.enableEncryption: true"},
			{"setParameter:\n  ttlMonitorSleepSecs: 30\n", native},
			{native, strings.Replace(native, "AES256-GCM", "AES256-CBC", 1)},
			{native, strings.Replace(native, "vault.example.com", "evil.example.com", 1)},
			{native, native + "    serverCAFile: /tmp/ca.pem\n"},
			{native, "security:\n  enableEncryption: true\n  encryptionCipherMode: AES256-GCM\n"},
			{native, ""},
			// Order-dependent duplicate spellings must never compare equal.
			{"security:\n  enableEncryption: true\n", "security:\n  enableEncryption: true\nsecurity.enableEncryption: false\n"},
		} {
			refused(t, p.Validate(t.Context(), cluster(edit.old), cluster(edit.next)))
		}
	})
}
