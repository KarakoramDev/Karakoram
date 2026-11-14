// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package supabase

import (
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
)

func (*Provider) SupportsEncryption(version string) bool {
	return len(version) >= 3 && version[:3] == "17."
}

func (p *Provider) ValidateEncryption(spec domain.ClusterSpec) error {
	if spec.Encryption != nil && !p.SupportsEncryption(spec.Version) {
		return engine.InvalidField("spec.encryption", "UnsupportedVersion", "spec.encryption requires Supabase PostgreSQL 17; version %s is not supported", spec.Version)
	}
	return nil
}

var _ engine.EncryptionVersionSupport = (*Provider)(nil)
