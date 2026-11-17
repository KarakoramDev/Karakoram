// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package engine

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
)

func TestObserveEncryptionStates(t *testing.T) {
	at := time.Unix(100, 0)
	c := &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "manual", KMS: "vault", UID: "own"}}}
	for _, tc := range []struct {
		name   string
		states []string
		state  string
		locked []string
		kms    string
	}{
		{"unlocked", []string{"Unlocked", "Unlocked"}, "Unlocked", []string{}, "True"},
		{"locked", []string{"Locked", "KeyMismatch"}, "Locked", []string{"a", "z"}, "True"},
		{"partial", []string{"Locked", "Unlocked"}, "PartiallyLocked", []string{"z"}, "True"},
		{"unreachable", []string{"KMSUnreachable", "Unlocked"}, "KMSUnreachable", []string{}, "False"},
		{"unlocking", []string{"Unlocking", "Unlocked"}, "Unknown", []string{}, "Unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := domain.ClusterStatus{Members: []domain.MemberStatus{{Name: "z", Health: true, Agent: domain.AgentStatus{Healthy: true, Encryption: tc.states[0]}}, {Name: "a", Health: true, Agent: domain.AgentStatus{Healthy: true, Encryption: tc.states[1]}}, {Name: "proxy", Health: true}}}
			ObserveEncryption(&status, c, nil, at)
			if status.Encryption.Mode != "manual" || status.Encryption.KMS != "vault" || status.Encryption.State != tc.state || !reflect.DeepEqual(status.Encryption.LockedMembers, tc.locked) {
				t.Fatalf("projection: %+v", status.Encryption)
			}
			for _, member := range status.Members[:2] {
				if member.Agent.Encryption != "Unlocked" && member.Health {
					t.Fatalf("locked member healthy: %+v", member)
				}
				if !member.Agent.Healthy {
					t.Fatal("lost agent connectivity")
				}
			}
			if !status.Members[2].Health {
				t.Fatal("auxiliary member changed")
			}
			for _, condition := range status.Conditions {
				if condition.Type == "KMSReachable" && condition.Status != tc.kms {
					t.Fatal(condition)
				}
				if condition.Type == "Locked" {
					if (condition.Status == "True") != (len(tc.locked) > 0) {
						t.Fatal(condition)
					}
					if len(tc.locked) > 0 && (!strings.Contains(condition.Message, "karactl clusters unlock") || !strings.Contains(condition.Message, "web UI") || !strings.Contains(condition.Message, "MCP cannot unlock")) {
						t.Fatal(condition)
					}
				}
			}
		})
	}
}

func TestObserveEncryptionMissingKMSKey(t *testing.T) {
	at := time.Unix(100, 0)
	c := &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "automatic", KMS: "vault", UID: "own"}}}
	keys := []domain.KeyringEntry{{ID: "root", ClusterUID: "own", Key: domain.KMSKeyIdentity{Name: "transit/cluster"}}}
	status := domain.ClusterStatus{Phase: domain.PhaseReady, Members: []domain.MemberStatus{{Name: "data", Health: true, Agent: domain.AgentStatus{Encryption: encryption.StateKMSKeyNotFound}}}}
	ObserveEncryption(&status, c, keys, at)
	if status.Encryption.State != encryption.StateLocked || len(status.Encryption.LockedMembers) != 1 || status.Members[0].Health || status.Phase != domain.PhaseDegraded {
		t.Fatalf("missing key health: %+v", status)
	}
	for _, kind := range []string{encryption.ConditionLocked, encryption.ConditionKMSReachable} {
		found := false
		for _, condition := range status.Conditions {
			if condition.Type != kind {
				continue
			}
			found = true
			if kind == encryption.ConditionLocked && condition.Status != "True" {
				t.Fatal(condition)
			}
			if kind == encryption.ConditionKMSReachable && (condition.Status != "False" || condition.Reason != "KMSKeyNotFound" || !strings.Contains(condition.Message, "transit/cluster")) {
				t.Fatal(condition)
			}
		}
		if !found {
			t.Fatalf("missing condition %s", kind)
		}
	}
	c.Status = status
	status.Members[0].Agent.Encryption = encryption.StateUnlocked
	ObserveEncryption(&status, c, keys, at.Add(time.Minute))
	for _, condition := range status.Conditions {
		if condition.Type == encryption.ConditionKMSReachable && (condition.Status != "True" || condition.Reason != "Reachable") {
			t.Fatal(condition)
		}
	}
}

func TestObserveEncryptionInventoryTransitions(t *testing.T) {
	at := time.Unix(100, 0)
	rotation := &domain.KeyRotation{OperationID: "rotation"}
	c := &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "automatic", KMS: "vault", UID: "own"}}, Status: domain.ClusterStatus{Encryption: &domain.ClusterEncryptionStatus{LastRotation: rotation}}}
	keys := []domain.KeyringEntry{{ID: "z", ClusterUID: "own", KCV: "own-kcv", Key: domain.KMSKeyIdentity{Name: "transit", Version: 2}}, {ID: "a", ClusterUID: "source", Imported: true}}
	status := domain.ClusterStatus{Members: []domain.MemberStatus{{Name: "m0", Agent: domain.AgentStatus{Encryption: "Locked"}}}}
	ObserveEncryption(&status, c, keys, at)
	if status.Encryption.LastRotation != rotation || len(status.Encryption.Keys) != 2 || status.Encryption.Keys[0].ID != "a" || status.Encryption.Keys[0].Active || !status.Encryption.Keys[1].Active || status.Encryption.Keys[1].KMSKey.Version != 2 || status.Encryption.Keys[1].KCV != "own-kcv" {
		t.Fatal(status.Encryption)
	}
	c.Status = status
	// Providers may rebuild conditions from scratch on every observation.
	status.Conditions = nil
	ObserveEncryption(&status, c, keys, at.Add(time.Minute))
	for _, condition := range status.Conditions {
		if !condition.LastTransitionTime.Equal(at) {
			t.Fatal(condition)
		}
	}
	status.Members[0].Agent.Encryption = encryption.StateUnlocked
	ObserveEncryption(&status, c, keys, at.Add(2*time.Minute))
	for _, condition := range status.Conditions {
		want := at
		if condition.Type == "Locked" {
			want = at.Add(2 * time.Minute)
		}
		if !condition.LastTransitionTime.Equal(want) {
			t.Fatal(condition)
		}
	}
	status.Members[0].Agent.Encryption = encryption.StateKMSUnreachable
	ObserveEncryption(&status, c, keys, at.Add(3*time.Minute))
	for _, condition := range status.Conditions {
		if condition.Type == "KMSReachable" && (condition.Status != "False" || !condition.LastTransitionTime.Equal(at.Add(3*time.Minute))) {
			t.Fatal(condition)
		}
	}
	status.Members[0].Agent.Encryption = encryption.StateUnlocked
	ObserveEncryption(&status, c, keys, at.Add(4*time.Minute))
	for _, condition := range status.Conditions {
		if condition.Type == "KMSReachable" && (condition.Status != "True" || !condition.LastTransitionTime.Equal(at.Add(4*time.Minute))) {
			t.Fatal(condition)
		}
	}
}

func TestApplyAgentEncryption(t *testing.T) {
	member := domain.MemberStatus{Health: true, Agent: domain.AgentStatus{Healthy: true}}
	ApplyAgentEncryption(&member, &agentapi.EncryptionStatus{State: "KeyMismatch", Reason: "key check failed"})
	if member.Health || !member.Agent.Healthy || member.Agent.Encryption != "KeyMismatch" || member.Agent.EncryptionReason != "key check failed" {
		t.Fatal(member)
	}
	ApplyAgentEncryption(&member, nil)
	if member.Agent.Encryption != "" || member.Agent.EncryptionReason != "" {
		t.Fatal(member)
	}
}

func TestObserveEncryptionUnencrypted(t *testing.T) {
	status := domain.ClusterStatus{Members: []domain.MemberStatus{{Health: true}}}
	ObserveEncryption(&status, &domain.Cluster{}, nil, time.Now())
	if status.Encryption != nil || len(status.Conditions) != 0 || !status.Members[0].Health {
		t.Fatal(status)
	}
}

func TestFreshEncryptionDoesNotMutateSnapshot(t *testing.T) {
	at := time.Now()
	status := domain.ClusterStatus{Phase: domain.PhaseCreating, Encryption: &domain.ClusterEncryptionStatus{State: "Unlocked"}, Members: []domain.MemberStatus{{Name: "m0", Health: true, Agent: domain.AgentStatus{Encryption: "Locked"}}}}
	fresh := FreshStatus(status, at)
	if fresh.Encryption.State != "Locked" || fresh.Members[0].Health {
		t.Fatal(fresh)
	}
	if status.Encryption.State != "Unlocked" || !status.Members[0].Health {
		t.Fatal("mutated original", status)
	}
}

type statusEncryptionSource struct {
	EncryptionSource
	keys []domain.KeyringEntry
	err  error
}

func (s statusEncryptionSource) EncryptionKeyring(context.Context, *domain.Cluster) ([]domain.KeyringEntry, error) {
	return s.keys, s.err
}

func TestObserveStatusProjectsEncryption(t *testing.T) {
	at := time.Now()
	c := &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "manual", KMS: "vault", UID: "own"}}}
	source := statusEncryptionSource{keys: []domain.KeyringEntry{{ID: "own-1", ClusterUID: "own"}}}
	provider := observationProvider{observe: func(context.Context, *Context) (domain.ClusterStatus, error) {
		status := readyObservation(at)
		status.Members[0].Agent.Encryption = "Locked"
		return status, nil
	}}
	rc := &Context{Cluster: c, Clock: observationClock{at: at}, Encryption: source}
	status, err := ObserveStatus(t.Context(), provider, rc)
	if err != nil || status.Encryption == nil || status.Encryption.State != "Locked" || len(status.Encryption.Keys) != 1 || status.Members[0].Health {
		t.Fatal(status, err)
	}
	source.err = errors.New("keyring read failed")
	rc.Encryption = source
	if _, err := ObserveStatus(t.Context(), provider, rc); !errors.Is(err, source.err) {
		t.Fatal("lost keyring read error", err)
	}
}

func TestObserveEncryptionPreservesDurableConditions(t *testing.T) {
	at := time.Unix(100, 0)
	warning := domain.Condition{Type: "EncryptionKeyReachableFromPlatform", Status: "True", Reason: "SamePlatform", Message: "KMS credential is reachable from the platform", LastTransitionTime: at}
	rotation := domain.Condition{Type: encryption.ConditionKeyRotation, Status: "True", Reason: "Succeeded", LastTransitionTime: at}
	c := &domain.Cluster{
		Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "automatic", KMS: "vault"}},
		Status: domain.ClusterStatus{Conditions: []domain.Condition{
			warning, rotation, {Type: "Healthy", Status: "True"},
		}},
	}
	var status domain.ClusterStatus
	ObserveEncryption(&status, c, nil, at.Add(time.Minute))
	for _, want := range []domain.Condition{warning, rotation} {
		found := false
		for _, got := range status.Conditions {
			if got.Type == want.Type {
				found = true
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("durable condition changed: %+v", got)
				}
			}
			if got.Type == "Healthy" {
				t.Fatal("copied unrelated condition")
			}
		}
		if !found {
			t.Fatalf("lost durable condition %s", want.Type)
		}
	}
	// A newly published rotation outcome takes precedence over the old one.
	newRotation := rotation
	newRotation.Reason = "Failed"
	status.Conditions = []domain.Condition{newRotation}
	ObserveEncryption(&status, c, nil, at.Add(2*time.Minute))
	for _, got := range status.Conditions {
		if got.Type == rotation.Type && !reflect.DeepEqual(got, newRotation) {
			t.Fatal("replaced new outcome with old condition")
		}
	}
}

func TestMissingEncryptionReportFencesReady(t *testing.T) {
	for _, state := range []string{"", "Unknown", "Unlocking"} {
		c := &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "manual", KMS: "kms"}}}
		status := domain.ClusterStatus{
			Phase:      domain.PhaseReady,
			Members:    []domain.MemberStatus{{Name: "data", Role: "data", Health: true, Agent: domain.AgentStatus{Healthy: true, Encryption: state}}},
			Conditions: []domain.Condition{{Type: "Ready", Status: "True"}, {Type: "Healthy", Status: "True"}},
		}
		ObserveEncryption(&status, c, nil, time.Now())
		if status.Encryption.State == "Unlocked" || status.Phase == domain.PhaseReady || status.Members[0].Health {
			t.Fatal("unknown encryption reported ready", state)
		}
		for _, condition := range status.Conditions {
			if condition.Type == "Locked" && condition.Status != "Unknown" {
				t.Fatal("missing report not unknown")
			}
			if readinessCondition(condition) && condition.Status == "True" {
				t.Fatal("readiness contradicts encryption")
			}
		}
	}
}
