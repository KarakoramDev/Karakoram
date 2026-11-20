// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package engine

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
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
		{"locked", []string{"Locked", "KeyMismatch"}, "Locked", []string{"a", "z"}, "Unknown"},
		{"partial", []string{"Locked", "Unlocked"}, "PartiallyLocked", []string{"z"}, "Unknown"},
		{"mismatch", []string{"KeyMismatch", "Unlocked"}, "PartiallyLocked", []string{"z"}, "True"},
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

// Manual-mode agents waiting for a human never contact the KMS, so a deleted
// key cannot be observed there; the condition must not claim reachability.
func TestObserveEncryptionManualLockedKMSUnknown(t *testing.T) {
	at := time.Unix(100, 0)
	keys := []domain.KeyringEntry{{ID: "root", ClusterUID: "own", Key: domain.KMSKeyIdentity{Name: "transit/cluster"}}}
	for _, tc := range []struct {
		mode, state, status, reason string
	}{
		{encryption.ModeManual, encryption.StateLocked, "Unknown", "ManualUnlockPending"},
		{encryption.ModeManual, encryption.StateUnlocked, "True", "Reachable"},
		{encryption.ModeManual, encryption.StateKMSKeyNotFound, "False", "KMSKeyNotFound"},
		{encryption.ModeAutomatic, encryption.StateLocked, "True", "Reachable"},
	} {
		t.Run(tc.mode+"/"+tc.state, func(t *testing.T) {
			c := &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: tc.mode, KMS: "vault", UID: "own"}}}
			status := domain.ClusterStatus{Members: []domain.MemberStatus{{Name: "data", Agent: domain.AgentStatus{Healthy: true, Encryption: tc.state}}}}
			ObserveEncryption(&status, c, keys, at)
			found := false
			for _, condition := range status.Conditions {
				if condition.Type != encryption.ConditionKMSReachable {
					continue
				}
				found = true
				if condition.Status != tc.status || condition.Reason != tc.reason {
					t.Fatalf("KMSReachable=%+v", condition)
				}
				if tc.reason == "ManualUnlockPending" && (strings.Contains(condition.Message, "No member reports") || !strings.Contains(condition.Message, "unlock")) {
					t.Fatalf("misleading manual message: %q", condition.Message)
				}
			}
			if !found {
				t.Fatal("KMSReachable missing")
			}
			// Freshness projections must keep the same honest answer.
			fresh := FreshStatus(status, at)
			for _, condition := range fresh.Conditions {
				if condition.Type == encryption.ConditionKMSReachable && (condition.Status != tc.status || condition.Reason != tc.reason) {
					t.Fatalf("fresh KMSReachable=%+v", condition)
				}
			}
		})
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

func TestObserveEncryptionExcludesAbsentMembers(t *testing.T) {
	at := time.Unix(100, 0)
	c := &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "manual", KMS: "kms"}}}
	for _, state := range []string{"VOLUME_LOST"} {
		t.Run(state, func(t *testing.T) {
			status := domain.ClusterStatus{
				Phase: domain.PhaseReady,
				Members: []domain.MemberStatus{
					{Name: "p0", Role: "data", State: state, Health: true},
					{Name: "p1", Role: "primary", Health: true, Agent: domain.AgentStatus{Healthy: true, Encryption: "Unlocked"}},
					{Name: "p2", Role: "replica", Health: true, Agent: domain.AgentStatus{Healthy: true, Encryption: "Unlocked"}},
					{Name: "p3", Role: "data", State: "starting", Health: true},
				},
				Conditions: []domain.Condition{{Type: "Ready", Status: "True"}, {Type: "Healthy", Status: "True"}},
			}
			if err := json.Unmarshal([]byte(`{"encryptionExcluded":true}`), &status.Members[3]); err != nil {
				t.Fatal(err)
			}
			if state == "VOLUME_LOST" {
				ApplyRuntimeRecoveryStatus(&status, "p0", "volume0", RuntimeRecovery{VolumeLost: true}, at)
			}
			beforeMembers := append([]domain.MemberStatus(nil), status.Members...)
			beforeConditions := append([]domain.Condition(nil), status.Conditions...)
			beforePhase, beforeMessage := status.Phase, status.Message
			ObserveEncryption(&status, c, nil, at)
			if status.Encryption.State != "Unlocked" || len(status.Encryption.LockedMembers) != 0 {
				t.Fatalf("absent member obscured survivors: %+v", status.Encryption)
			}
			if !reflect.DeepEqual(status.Members, beforeMembers) || status.Phase != beforePhase || status.Message != beforeMessage {
				t.Fatalf("changed lifecycle health/diagnostic: %+v", status)
			}
			for i, want := range beforeConditions {
				if status.Conditions[i] != want {
					t.Fatalf("changed lifecycle/readiness condition: %+v", status.Conditions[i])
				}
			}
			for _, condition := range status.Conditions {
				if condition.Type == encryption.ConditionLocked && condition.Status != "False" ||
					condition.Type == encryption.ConditionKMSReachable && condition.Status != "True" {
					t.Fatal(condition)
				}
			}
		})
	}
}

type encryptionLifecycleProvider struct {
	observationProvider
}

func (encryptionLifecycleProvider) DataMembers(*domain.Cluster) []string {
	return []string{"lost", "planned", "survivor"}
}

func TestObserveStatusExcludesEncryptionLifecycleMembers(t *testing.T) {
	at := time.Now()
	c := &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "manual", KMS: "kms"}}}
	p := encryptionLifecycleProvider{observationProvider{observe: func(context.Context, *Context) (domain.ClusterStatus, error) {
		status := readyObservation(at)
		// Decode engine-provided lifecycle metadata, also exercising persisted
		// status projection without changing user-visible starting/unknown states.
		if err := json.Unmarshal([]byte(`[{"name":"lost","role":"data","state":"VOLUME_LOST","health":true},{"name":"planned","role":"unknown","state":"starting","health":true,"encryptionExcluded":true},{"name":"survivor","role":"data","health":true,"agent":{"healthy":true,"encryption":"Unlocked"}}]`), &status.Members); err != nil {
			t.Fatal(err)
		}
		status.Phase = domain.PhaseDegraded
		status.Members[0].Health = false
		status.Members[1].Health = false
		status.Members[2].Agent.LastSeen = at
		return status, nil
	}}}
	status, err := ObserveStatus(t.Context(), p, &Context{Cluster: c, Clock: observationClock{at: at}})
	if err != nil {
		t.Fatal(err)
	}
	if status.Encryption.State != "Unlocked" {
		t.Fatalf("lifecycle members fenced survivors: %+v", status)
	}
	for _, member := range status.Members[:2] {
		if member.Agent.Encryption != "" || member.Health {
			t.Fatalf("pre-observation changed excluded member: %+v", member)
		}
	}
}

func TestObserveEncryptionDeployedMissingReport(t *testing.T) {
	for _, state := range []string{"primary", "unknown", "starting", "UNREACHABLE", "OFFLINE", "stopped"} {
		t.Run(state, func(t *testing.T) {
			status := domain.ClusterStatus{Phase: domain.PhaseReady, Members: []domain.MemberStatus{
				{Name: "missing", Role: "data", State: state, Health: true},
				{Name: "survivor", Role: "data", Health: true, Agent: domain.AgentStatus{Encryption: "Unlocked"}},
			}, Conditions: []domain.Condition{{Type: "Ready", Status: "True"}}}
			ObserveEncryption(&status, &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "manual"}}}, nil, time.Now())
			if status.Encryption.State != "Unknown" || status.Members[0].Agent.Encryption != "Unknown" || status.Members[0].Health ||
				status.Phase != domain.PhaseDegraded || status.Conditions[0].Reason != "EncryptionUnavailable" {
				t.Fatalf("missing deployed report was ignored: %+v", status)
			}
		})
	}
}

func TestObserveEncryptionNoParticipantsRemainsUnknown(t *testing.T) {
	status := domain.ClusterStatus{Members: []domain.MemberStatus{{Name: "lost", Role: "data", State: "VOLUME_LOST"}}}
	ObserveEncryption(&status, &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "manual"}}}, nil, time.Now())
	if status.Encryption.State != "Unknown" {
		t.Fatal(status.Encryption)
	}
}

func TestObserveEncryptionExcludesConfirmedRuntimeAbsence(t *testing.T) {
	for _, report := range []string{"", "Locked", "KMSUnreachable"} {
		status := domain.ClusterStatus{
			Members: []domain.MemberStatus{
				{Name: "absent", Role: "data", State: "unknown", Health: true, Agent: domain.AgentStatus{Encryption: report}},
				{Name: "survivor", Role: "data", Health: true, Agent: domain.AgentStatus{Encryption: "Unlocked"}},
			},
			Conditions: []domain.Condition{{Type: "MemberRuntimeAbsent", Key: "absent", Status: "True"}},
		}
		ObserveEncryption(&status, &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: "manual"}}}, nil, time.Now())
		want := "Unlocked"
		if report == "KMSUnreachable" {
			// A reported KMS failure is never muted by lifecycle exclusion.
			want = "KMSUnreachable"
		}
		if status.Encryption.State != want || len(status.Encryption.LockedMembers) != 0 || !status.Members[0].Health || status.Members[0].Agent.Encryption != report {
			t.Fatalf("confirmed runtime absence counted report %q: %+v", report, status)
		}
	}
}

// Lifecycle exclusion skips readiness, lock and Unknown accounting only; a KMS
// failure reported by an excluded member still reaches KMSReachable.
func TestObserveEncryptionExcludedMemberKMSFailure(t *testing.T) {
	for _, mode := range []string{"automatic", "manual"} {
		for _, report := range []string{encryption.StateKMSUnreachable, encryption.StateKMSKeyNotFound} {
			for _, lifecycle := range []string{"excluded", "volume-lost"} {
				t.Run(mode+"/"+report+"/"+lifecycle, func(t *testing.T) {
					excluded := domain.MemberStatus{Name: "joiner", Role: "data", State: "starting", Agent: domain.AgentStatus{Healthy: true, Encryption: report}}
					if lifecycle == "volume-lost" {
						excluded.State = "VOLUME_LOST"
					} else if err := json.Unmarshal([]byte(`{"encryptionExcluded":true}`), &excluded); err != nil {
						t.Fatal(err)
					}
					survivor := "Unlocked"
					if mode == "manual" {
						survivor = encryption.StateLocked
					}
					status := domain.ClusterStatus{Members: []domain.MemberStatus{
						excluded,
						{Name: "survivor", Role: "data", Health: true, Agent: domain.AgentStatus{Healthy: true, Encryption: survivor}},
					}}
					c := &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{Mode: mode, KMS: "kms"}}}
					ObserveEncryption(&status, c, nil, time.Unix(100, 0))
					found := false
					for _, condition := range status.Conditions {
						if condition.Type != encryption.ConditionKMSReachable {
							continue
						}
						found = true
						if condition.Status != "False" || condition.Reason != report {
							t.Fatalf("excluded member's %s was muted: %+v", report, condition)
						}
					}
					if !found {
						t.Fatal("KMSReachable condition missing")
					}
					if slices.Contains(status.Encryption.LockedMembers, "joiner") {
						t.Fatalf("excluded member entered lock accounting: %+v", status.Encryption)
					}
				})
			}
		}
	}
}
