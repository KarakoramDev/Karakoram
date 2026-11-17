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
// The reconciler durably consumes the attempt before invoking this method.
func (*Core) RotateEngineKeys(ctx context.Context, rc *engine.Context) error {
	if rc.Cluster.Spec.Encryption == nil {
		return nil
	}
	s, err := load(rc.Cluster)
	if err != nil {
		return err
	}
	ctx = freshMySQLReads(ctx)
	members := s.data()
	if want := rc.Cluster.Spec.Components.Engine.Replicas; want < 1 || len(members) != want {
		return fmt.Errorf("rotation preflight: found %d data members, expected %d", len(members), want)
	}
	var expected, identities map[string]string
	var statuses []myspec.StatusResponse
	if rc.Cluster.Spec.Topology.Type == "group" {
		statuses = make([]myspec.StatusResponse, len(members))
	}
	for i, member := range members {
		if err := donorRuntimePresent(ctx, rc, member); err != nil {
			return fmt.Errorf("rotation preflight on member %s: runtime identity unavailable: %w", member.Name, err)
		}
		st, err := live(ctx, rc, member.Name)
		if err != nil {
			return fmt.Errorf("rotation preflight on member %s: %w", member.Name, err)
		}
		if st.GaleraEvicted {
			return fmt.Errorf("rotation preflight on member %s: evicted by Galera", member.Name)
		}
		if !st.Online(rc.Cluster.Spec.Provider == myspec.EnginePXC) {
			return fmt.Errorf("rotation preflight on member %s: expected ONLINE participant, local state %s", member.Name, st.MemberState)
		}
		if rc.Cluster.Spec.Provider == myspec.EnginePXC {
			native, err := galeraStatus(ctx, rc, member.Name)
			if err != nil {
				return fmt.Errorf("rotation preflight on member %s: %w", member.Name, err)
			}
			if !native.Eligible() || native.ClusterSize != len(members) {
				return fmt.Errorf("rotation preflight on member %s: expected %d Primary/Synced members, wsrep cluster size %d, status %s, local state %s", member.Name, len(members), native.ClusterSize, native.ClusterStatus, native.LocalStateComment)
			}
		}
		if statuses != nil {
			statuses[i] = st
		}
	}
	if rc.Cluster.Spec.Topology.Type == "group" {
		expected = make(map[string]string, len(members))
		identities = make(map[string]string, len(members))
		primary := -1
		for i, member := range members {
			st := statuses[i]
			if st.ServerUUID == "" {
				return fmt.Errorf("rotation preflight on member %s: native server identity unavailable", member.Name)
			}
			expected[st.ServerUUID] = member.Name
			identities[member.Name] = st.ServerUUID
			if onlinePrimary(st) {
				if primary >= 0 {
					return fmt.Errorf("rotation preflight: multiple ONLINE primaries")
				}
				primary = i
			}
		}
		if len(expected) != len(members) {
			return fmt.Errorf("rotation preflight: group member identities are not unique")
		}
		for i, member := range members {
			if err := verifyRotationGroupMembership(statuses[i], expected); err != nil {
				return fmt.Errorf("rotation preflight on member %s: %w", member.Name, err)
			}
		}
		if primary < 0 {
			return fmt.Errorf("engine-key rotation requires an ONLINE primary")
		}
		members[0], members[primary] = members[primary], members[0]
	}
	barrier := ""
	for i, member := range members {
		request := myspec.EncryptionRotationRequest{ExpectedServerUUID: identities[member.Name], RotateInnoDB: expected != nil && i == 0}
		var response myspec.EncryptionRotationResponse
		if err := mysqlAction(ctx, rc, member.Name, myspec.ActionRotateEncryption, request, &response); err != nil {
			return fmt.Errorf("engine-key rotation failed on member %s: %w", member.Name, err)
		}
		if expected != nil {
			if response.ServerUUID != request.ExpectedServerUUID || response.InnoDBRotated != request.RotateInnoDB {
				return fmt.Errorf("engine-key rotation on member %s: executor receipt mismatch (server %s, InnoDB executed=%t)", member.Name, response.ServerUUID, response.InnoDBRotated)
			}
			if i == 0 {
				barrier = response.GTIDExecuted
				if barrier == "" {
					return fmt.Errorf("engine-key rotation on member %s: InnoDB executed but GTID barrier unavailable", member.Name)
				}
			}
		}
		if rc.RotationProgress != nil {
			if err := rc.RotationProgress(ctx, member.Name); err != nil {
				return fmt.Errorf("engine-key rotation completed on member %s but receipt persistence failed: %w", member.Name, err)
			}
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
			request := myspec.EncryptionRotationRequest{ExpectedServerUUID: identities[member.Name], BarrierGTID: barrier}
			var response myspec.EncryptionRotationResponse
			if err := mysqlAction(ctx, rc, member.Name, myspec.ActionRotateEncryption, request, &response); err != nil {
				return fmt.Errorf("rotation verification on member %s: %w", member.Name, err)
			}
			if response.ServerUUID != request.ExpectedServerUUID {
				return fmt.Errorf("rotation verification on member %s: server identity changed", member.Name)
			}
			st, err := live(ctx, rc, member.Name)
			if err != nil {
				return fmt.Errorf("rotation verification on member %s: %w", member.Name, err)
			}
			if err := verifyRotationGroupMembership(st, expected); err != nil {
				return fmt.Errorf("rotation verification on member %s: %w", member.Name, err)
			}
		}
	}
	return nil
}

func verifyRotationGroupMembership(st myspec.StatusResponse, expected map[string]string) error {
	if !st.Online(false) || st.GroupView == nil || len(st.GroupView.Members) != len(expected) {
		return fmt.Errorf("expected %d ONLINE group members, local state %s; complete membership unavailable", len(expected), st.MemberState)
	}
	for _, peer := range st.GroupView.Members {
		if peer.State != "ONLINE" {
			return fmt.Errorf("group member %s is %s, expected ONLINE", peer.ID, peer.State)
		}
		if _, ok := expected[peer.ID]; !ok {
			return fmt.Errorf("unexpected group member %s", peer.ID)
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
			return fmt.Errorf("expected exactly one ONLINE membership entry for member %s (%s), found %d", name, id, matches)
		}
	}
	return nil
}
