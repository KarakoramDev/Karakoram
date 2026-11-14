// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package psmdb

import (
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
)

var _ engine.EncryptionCapable = (*Provider)(nil)

// ValidateEncryption refuses encryption at rest: MongoDB backups must be
// encrypted before they leave the member, and PBM offers only server-side
// encryption (ADR 0071).
func (*Provider) ValidateEncryption(spec domain.ClusterSpec) error {
	if spec.Encryption == nil {
		return nil
	}
	return engine.InvalidField("spec.encryption", domain.ReasonUnsupported, "encryption is not yet supported for MongoDB; planned for a later release")
}

// validateNativeEncryptionEngineConfig refuses mongod native encryption
// settings (security.enableEncryption, security.encryptionCipherMode,
// security.vault) in engineConfig on new clusters and on edits that add,
// change or remove them. Clusters that set them before v0.5.0 keep running with
// their values unchanged: mongod cannot read data encrypted under them without
// the same settings.
func validateNativeEncryptionEngineConfig(old *domain.Cluster, config string, overrides map[string]any) error {
	if old != nil && old.Spec.EngineConfig == config {
		return nil
	}
	next, err := agentapi.NativeEncryptionEngineConfig(overrides)
	if err != nil {
		return engine.InvalidField("spec.engineConfig", domain.ReasonInvalid, "%v", err)
	}
	previous := map[string]any{}
	if old != nil {
		prior, err := agentapi.ParseEngineConfig(old.Spec.EngineConfig)
		if err == nil {
			previous, err = agentapi.NativeEncryptionEngineConfig(prior)
		}
		if err != nil {
			// Ambiguous prior settings are kept only by an unchanged engineConfig.
			previous = nil
		}
	}
	if previous != nil && reflect.DeepEqual(next, previous) {
		return nil
	}
	if previous != nil && len(previous) == 0 {
		return engine.InvalidField("spec.engineConfig", domain.ReasonUnsupported, "engineConfig cannot set native MongoDB encryption (%s): encryption at rest is not yet supported for MongoDB; planned for a later release", strings.Join(slices.Sorted(maps.Keys(next)), ", "))
	}
	return engine.InvalidField("spec.engineConfig", domain.ReasonUnsupported, "engineConfig cannot add, change or remove native MongoDB encryption settings (security.enableEncryption, security.encryptionCipherMode, security.vault); clusters that already set them must keep their existing values")
}
