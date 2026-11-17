// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"fmt"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
)

// Each entry qualifies a PostgreSQL release with both matching pg_tde packages.
var qualifiedEncryption18 = map[string]string{
	"18.6.1": "1:2.2.2-1.noble",
}

func (*Core) SupportsEncryption(version string) bool {
	return major(version) == 17 || qualifiedEncryption18[version] != ""
}

func encryptionObservationReady(rc *engine.Context, report *agentapi.EncryptionStatus) bool {
	return rc.Cluster.Spec.Encryption == nil || report != nil && report.State == encryption.StateUnlocked
}

func (p *Core) ValidateEncryption(spec domain.ClusterSpec) error {
	if spec.Encryption == nil {
		return nil
	}
	if !p.SupportsEncryption(spec.Version) {
		if major(spec.Version) == 18 {
			return engine.InvalidField("spec.encryption", "UnsupportedVersion", "encryption on PostgreSQL 18 requires 18.6.1")
		}
		return engine.InvalidField("spec.encryption", "UnsupportedVersion", "spec.encryption requires PostgreSQL 17 or 18; version %s is not supported", spec.Version)
	}
	return nil
}

// ValidateEncryptionUpgrade rejects encrypted major-version upgrades before
// composed providers apply their narrower version catalogs.
func ValidateEncryptionUpgrade(old, next *domain.Cluster) error {
	if old != nil && old.Spec.Encryption != nil && major(next.Spec.Version) > major(old.Spec.Version) {
		return engine.InvalidField("spec.version", "EncryptedMajorUpgradeUnsupported", "major-version upgrade of encrypted clusters is not supported in this release; restore a logical copy into a new encrypted cluster")
	}
	return nil
}

// RotateEngineKeys rotates every independent replication group's principal keys.
// The reconciler consumes each attempt durably; earlier keys remain available.
func (*Core) RotateEngineKeys(ctx context.Context, rc *engine.Context) error {
	s, err := load(rc.Cluster)
	if err != nil {
		return err
	}
	for _, group := range s.groups() {
		leader, _, err := group.primary(ctx, rc)
		if err != nil {
			return err
		}
		if err = pgAction(ctx, rc, leader.Name, "encryption-rotate", struct{}{}, nil); err != nil {
			return err
		}
		if rc.RotationProgress != nil {
			if err := rc.RotationProgress(ctx, leader.Name); err != nil {
				return fmt.Errorf("engine-key rotation completed on member %s but receipt persistence failed: %w", leader.Name, err)
			}
		}
	}
	return nil
}

func encryptedBackupDeletionUnavailable() error {
	return fmt.Errorf("%w: encrypted backup deletion needs an unlocked member", engine.ErrUnavailable)
}

func requireUnlockedBackupMember(ctx context.Context, rc *engine.Context, member string) error {
	client, err := rc.Agents.Dial(ctx, rc.Cluster.Ref(), member)
	if err != nil {
		return encryptedBackupDeletionUnavailable()
	}
	defer client.Close()
	status, err := client.Status(ctx)
	if err != nil || status.Encryption == nil || status.Encryption.State != encryption.StateUnlocked {
		return encryptedBackupDeletionUnavailable()
	}
	return nil
}

var _ engine.EncryptionCapable = (*Core)(nil)
var _ engine.EncryptionRotator = (*Core)(nil)
var _ engine.EncryptionVersionSupport = (*Core)(nil)
