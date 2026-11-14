// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package engine

import (
	"context"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
)

// EncryptionCapable is implemented by providers that support encryption at
// rest (ADR 0071). ValidateEncryption returns nil when spec (with
// spec.Encryption set) is supported, or an *ValidationError on field
// "spec.encryption" (or a narrower field) explaining why not. Providers that
// do not implement it reject spec.encryption.
type EncryptionCapable interface {
	ValidateEncryption(spec domain.ClusterSpec) error
}

// EncryptionVersionSupport reports encryption support for a catalog version.
type EncryptionVersionSupport interface {
	SupportsEncryption(version string) bool
}

// EncryptionSource builds the public, non-secret member encryption
// configuration from the cluster spec, its keyring and the KMS provider.
// It returns nil, nil for unencrypted clusters.
type EncryptionSource interface {
	MemberEncryption(ctx context.Context, c *domain.Cluster) (*agentapi.EncryptionConfig, error)
}

// EncryptionRotator is implemented by providers that can rotate engine master
// keys online. The generic rotate operation first rewraps every keyring entry
// under the newest KMS key version, then calls RotateEngineKeys once per
// operation attempt; implementations must be idempotent (a retried rotation
// creating one more engine key version is acceptable, losing one is not).
type EncryptionRotator interface {
	RotateEngineKeys(ctx context.Context, rc *Context) error
}
