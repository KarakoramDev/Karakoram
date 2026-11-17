// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package mysql

import (
	"context"
	"fmt"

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

// InnoDB rotation replicates from the GR primary. Every member also rotates its
// local binlog key; PXC performs all rotations with session replication disabled.
// Retries retain all earlier key versions and may safely create another version.
func (*Core) RotateEngineKeys(ctx context.Context, rc *engine.Context) error {
	if rc.Cluster.Spec.Encryption == nil {
		return nil
	}
	s, err := load(rc.Cluster)
	if err != nil {
		return err
	}
	members := s.data()
	if want := rc.Cluster.Spec.Components.Engine.Replicas; want < 1 || len(members) != want {
		return fmt.Errorf("rotation preflight: found %d data members, expected %d", len(members), want)
	}
	var expected map[string]string
	if rc.Cluster.Spec.Topology.Type == "group" {
		expected = make(map[string]string, len(members))
		primary := -1
		for i, member := range members {
			st, err := live(ctx, rc, member.Name)
			if err != nil {
				return fmt.Errorf("rotation preflight on member %s: %w", member.Name, err)
			}
			if st.ServerUUID == "" {
				return fmt.Errorf("rotation preflight on member %s: native server identity unavailable", member.Name)
			}
			expected[st.ServerUUID] = member.Name
			if onlinePrimary(st) {
				primary = i
			}
		}
		if len(expected) != len(members) {
			return fmt.Errorf("rotation preflight: group member identities are not unique")
		}
		if primary < 0 {
			return fmt.Errorf("engine-key rotation requires an ONLINE primary")
		}
		members[0], members[primary] = members[primary], members[0]
	}
	for _, member := range members {
		if err := mysqlAction(ctx, rc, member.Name, myspec.ActionRotateEncryption, struct{}{}, nil); err != nil {
			return fmt.Errorf("engine-key rotation failed on member %s: %w", member.Name, err)
		}
	}
	for _, member := range members {
		if rc.Cluster.Spec.Provider == myspec.EnginePXC {
			st, err := galeraStatus(ctx, rc, member.Name)
			if err != nil {
				return fmt.Errorf("rotation verification on member %s: %w", member.Name, err)
			}
			if !st.Eligible() || st.ClusterSize != len(members) {
				return fmt.Errorf("rotation verification on member %s: wsrep cluster size %d (expected %d), status %s, local state %s, ready=%t, connected=%t", member.Name, st.ClusterSize, len(members), st.ClusterStatus, st.LocalStateComment, st.Ready, st.Connected)
			}
		} else if rc.Cluster.Spec.Topology.Type == "group" {
			st, err := live(ctx, rc, member.Name)
			if err != nil {
				return fmt.Errorf("rotation verification on member %s: %w", member.Name, err)
			}
			if !st.Online(false) || st.GroupView == nil || len(st.GroupView.Members) != len(members) {
				return fmt.Errorf("rotation verification on member %s: expected %d ONLINE group members, local state %s; complete membership unavailable", member.Name, len(members), st.MemberState)
			}
			for _, peer := range st.GroupView.Members {
				if peer.State != "ONLINE" {
					return fmt.Errorf("rotation verification on member %s: group member %s is %s, expected ONLINE", member.Name, peer.ID, peer.State)
				}
				if _, ok := expected[peer.ID]; !ok {
					return fmt.Errorf("rotation verification on member %s: unexpected group member %s", member.Name, peer.ID)
				}
			}
			for id, name := range expected {
				matches := 0
				for _, peer := range st.GroupView.Members {
					if peer.ID == id {
						matches++
					}
				}
				if matches != 1 {
					return fmt.Errorf("rotation verification on member %s: expected exactly one ONLINE membership entry for member %s (%s), found %d", member.Name, name, id, matches)
				}
			}
		}
	}
	return nil
}
