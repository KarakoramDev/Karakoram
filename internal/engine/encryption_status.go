// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package engine

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
)

// encryptionKeyringSource optionally supplies the persisted public key identities.
// Loading these does not contact the KMS or unwrap any key.
type encryptionKeyringSource interface {
	EncryptionKeyring(context.Context, *domain.Cluster) ([]domain.KeyringEntry, error)
}

// ApplyAgentEncryption copies the optional agent report and withdraws database
// health while its keys are unavailable. Agent connectivity remains independent.
func ApplyAgentEncryption(member *domain.MemberStatus, report *agentapi.EncryptionStatus) {
	member.Agent.Encryption, member.Agent.EncryptionReason = "", ""
	member.Agent.EncryptionSession = ""
	if report != nil {
		member.Agent.Encryption, member.Agent.EncryptionReason = report.State, report.Reason
		member.Agent.EncryptionSession = report.Session
	}
	applyEncryptionHealth(member)
}

func applyEncryptionHealth(member *domain.MemberStatus) {
	switch member.Agent.Encryption {
	case "Unknown", encryption.StateLocked, encryption.StateKeyMismatch, encryption.StateKMSUnreachable, encryption.StateKMSKeyNotFound, encryption.StateUnlocking:
		member.Health = false
	}
}

// ObserveEncryption projects non-secret encryption inventory and member facts.
// LastRotation belongs to the durable rotation operation, not this observation.
func ObserveEncryption(status *domain.ClusterStatus, c *domain.Cluster, keys []domain.KeyringEntry, at time.Time) {
	if c.Spec.Encryption == nil {
		status.Encryption = nil
		return
	}
	projected := &domain.ClusterEncryptionStatus{Mode: c.Spec.Encryption.Mode, KMS: c.Spec.Encryption.KMS, Keys: make([]domain.ClusterKeyState, 0, len(keys))}
	if c.Status.Encryption != nil {
		projected.LastRotation = c.Status.Encryption.LastRotation
	}
	if status.Encryption != nil && status.Encryption.LastRotation != nil {
		projected.LastRotation = status.Encryption.LastRotation
	}
	for _, key := range keys {
		projected.Keys = append(projected.Keys, domain.ClusterKeyState{ID: key.ID, KMSKey: key.Key, KCV: key.KCV, Imported: key.Imported, Active: key.ClusterUID == c.Spec.Encryption.UID && !key.Imported})
	}
	slices.SortFunc(projected.Keys, func(a, b domain.ClusterKeyState) int { return strings.Compare(a.ID, b.ID) })
	status.Encryption = projected
	for _, old := range c.Status.Conditions {
		if !encryptionOwnedCondition(old.Type) {
			continue
		}
		if !slices.ContainsFunc(status.Conditions, func(condition domain.Condition) bool { return condition.Type == old.Type }) {
			status.Conditions = append(status.Conditions, old)
		}
	}
	observeEncryptionMembers(status, at)
}

func encryptionOwnedCondition(kind string) bool {
	return kind == encryption.ConditionLocked || kind == encryption.ConditionKMSReachable || kind == encryption.ConditionKeyRotation || kind == "EncryptionKeyReachableFromPlatform"
}

// PreserveEncryptionStatus restores durable encryption facts that a provider
// dropped while replacing cluster status during Sync: the last rotation outcome
// and encryption-owned conditions. ObserveEncryption reads both from the
// cluster, so without this a converged Sync silently erases them.
func PreserveEncryptionStatus(status *domain.ClusterStatus, before *domain.ClusterEncryptionStatus, conditions []domain.Condition) {
	if before != nil && before.LastRotation != nil && (status.Encryption == nil || status.Encryption.LastRotation == nil) {
		restored := *before
		if status.Encryption != nil {
			restored = *status.Encryption
			restored.LastRotation = before.LastRotation
		}
		status.Encryption = &restored
	}
	for _, old := range conditions {
		if encryptionOwnedCondition(old.Type) && !slices.ContainsFunc(status.Conditions, func(condition domain.Condition) bool { return condition.Type == old.Type }) {
			status.Conditions = append(status.Conditions, old)
		}
	}
}

// refreshEncryption preserves inventory on read-only freshness projections, which
// have no cluster spec or store access.
func refreshEncryption(status *domain.ClusterStatus, at time.Time) {
	if status.Encryption != nil {
		copy := *status.Encryption
		status.Encryption = &copy
		status.Members = slices.Clone(status.Members)
		observeEncryptionMembers(status, at)
	}
}

// encryptionMemberExcluded uses explicit lifecycle or confirmed runtime absence,
// never failed connectivity: deployed members still owe an encryption report.
func encryptionMemberExcluded(status *domain.ClusterStatus, member *domain.MemberStatus) bool {
	if member.EncryptionExcluded {
		return true
	}
	if member.State == "VOLUME_LOST" {
		return true
	}
	for _, condition := range status.Conditions {
		if condition.Type == "MemberRuntimeAbsent" && condition.Key == member.Name && condition.Status == "True" {
			return true
		}
	}
	return false
}

func observeEncryptionMembers(status *domain.ClusterStatus, at time.Time) {
	locked := []string{}
	dataMembers := 0
	kmsReachable := true
	keyNotFound := false
	unknown := false
	unavailable := false
	awaitingUnlock := false
	for i := range status.Members {
		member := &status.Members[i]
		// A member-reported KMS failure is real whatever its lifecycle;
		// exclusion only skips readiness, lock and Unknown accounting.
		if member.Agent.Encryption == encryption.StateKMSUnreachable {
			kmsReachable = false
		}
		if member.Agent.Encryption == encryption.StateKMSKeyNotFound {
			keyNotFound = true
		}
		if encryptionMemberExcluded(status, member) {
			continue
		}
		if member.Agent.Encryption == "" && (member.Role == "data" || member.Role == "primary" || member.Role == "replica" || member.Role == "secondary" || member.Role == "configsvr") {
			member.Agent.Encryption = "Unknown"
			member.Health = false
		}
		applyEncryptionHealth(member)
		// Auxiliary agents do not receive encryption configuration and thus do
		// not participate in the data-member lock count.
		if member.Agent.Encryption == "" {
			continue
		}
		dataMembers++
		if member.Agent.Encryption != encryption.StateUnlocked {
			unavailable = true
		}
		if member.Agent.Encryption == "Unknown" || member.Agent.Encryption == encryption.StateUnlocking {
			unknown = true
		}
		switch member.Agent.Encryption {
		case encryption.StateLocked, encryption.StateKeyMismatch, encryption.StateKMSKeyNotFound:
			locked = append(locked, member.Name)
		}
		if member.Agent.Encryption == encryption.StateLocked {
			awaitingUnlock = true
		}
	}
	slices.Sort(locked)
	status.Encryption.LockedMembers = locked
	status.Encryption.State = encryption.StateUnlocked
	if unknown || dataMembers == 0 {
		status.Encryption.State = "Unknown"
		unknown = true
	}
	if len(locked) > 0 {
		status.Encryption.State = "PartiallyLocked"
		if len(locked) == dataMembers {
			status.Encryption.State = encryption.StateLocked
		}
	}
	if !kmsReachable {
		status.Encryption.State = encryption.StateKMSUnreachable
	}
	lockedCondition := domain.Condition{Type: encryption.ConditionLocked, Status: "False", Reason: "Unlocked", Message: "No data members report locked encryption keys", LastTransitionTime: at}
	if unknown {
		lockedCondition.Status, lockedCondition.Reason, lockedCondition.Message = "Unknown", "EncryptionUnknown", "Encryption status is unavailable for a data member"
	}
	if len(locked) > 0 {
		lockedCondition.Status, lockedCondition.Reason = "True", "MembersLocked"
		lockedCondition.Message = "Locked members: " + strings.Join(locked, ", ") + "; unlock with karactl clusters unlock or the web UI. MCP cannot unlock."
	}
	kmsCondition := domain.Condition{Type: encryption.ConditionKMSReachable, Status: "True", Reason: "Reachable", Message: "No member reports an unreachable KMS", LastTransitionTime: at}
	if unknown {
		kmsCondition.Status, kmsCondition.Reason, kmsCondition.Message = "Unknown", "EncryptionUnknown", "KMS reachability is not established for every data member"
	}
	// A manual-mode agent waiting for a human never contacts the KMS, and the
	// control plane has no credential it may use to probe it: nothing
	// establishes reachability (or a missing key) until a human unlock does.
	if status.Encryption.Mode == encryption.ModeManual && awaitingUnlock && !unknown {
		kmsCondition.Status, kmsCondition.Reason = "Unknown", "ManualUnlockPending"
		kmsCondition.Message = "Manual mode: locked members wait for a human unlock and do not contact the KMS; the unlock response reports KMS and missing-key errors"
	}
	if !kmsReachable {
		kmsCondition.Status, kmsCondition.Reason, kmsCondition.Message = "False", "KMSUnreachable", "A member cannot reach the KMS"
	}
	if keyNotFound {
		names := []string{}
		for _, key := range status.Encryption.Keys {
			if key.KMSKey.Name != "" {
				names = append(names, key.KMSKey.Name)
			}
		}
		slices.Sort(names)
		names = slices.Compact(names)
		kmsCondition.Status, kmsCondition.Reason = "False", "KMSKeyNotFound"
		kmsCondition.Message = "Configured KMS key not found"
		if len(names) > 0 {
			kmsCondition.Message += ": " + strings.Join(names, ", ")
		}
	}
	for _, condition := range []domain.Condition{lockedCondition, kmsCondition} {
		found := false
		for i, old := range status.Conditions {
			if old.Type == condition.Type {
				if old.Status == condition.Status && old.Reason == condition.Reason {
					condition.LastTransitionTime = old.LastTransitionTime
				}
				status.Conditions[i] = condition
				found = true
				break
			}
		}
		if !found {
			status.Conditions = append(status.Conditions, condition)
		}
	}
	if unavailable || unknown {
		if status.Phase == domain.PhaseReady {
			status.Phase = domain.PhaseDegraded
		}
		for i := range status.Conditions {
			condition := &status.Conditions[i]
			if readinessCondition(*condition) && condition.Status == "True" {
				condition.Status, condition.Reason, condition.Message = "False", "EncryptionUnavailable", "Data member encryption keys are unavailable"
				condition.LastTransitionTime = at
			}
		}
	}
}
