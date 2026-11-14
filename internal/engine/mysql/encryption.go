// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package mysql

import (
	"context"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

var _ engine.EncryptionCapable = (*Core)(nil)
var _ engine.EncryptionRotator = (*Core)(nil)
var _ engine.EncryptionVersionSupport = (*Core)(nil)

func (*Core) SupportsEncryption(version string) bool {
	return major(version) == "8.4"
}

func (p *Core) ValidateEncryption(spec domain.ClusterSpec) error {
	if spec.Encryption != nil && !p.SupportsEncryption(spec.Version) {
		return engine.InvalidField("spec.encryption", domain.ReasonUnsupported, "encryption at rest requires MySQL/PXC 8.4; version %s is not supported", spec.Version)
	}
	return nil
}

// Retrying rotates once more, retaining every prior engine key in the broker.
// PXC additionally rotates Galera GCache keys. That statement can propagate
// across the cluster, so visiting every member may create multiple new versions.
func (*Core) RotateEngineKeys(ctx context.Context, rc *engine.Context) error {
	if rc.Cluster.Spec.Encryption == nil {
		return nil
	}
	s, err := load(rc.Cluster)
	if err != nil {
		return err
	}
	for _, member := range s.data() {
		if err := mysqlAction(ctx, rc, member.Name, myspec.ActionRotateEncryption, struct{}{}, nil); err != nil {
			return err
		}
	}
	return nil
}
