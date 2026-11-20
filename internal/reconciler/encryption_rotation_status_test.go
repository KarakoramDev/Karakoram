// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package reconciler

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/infra/fake"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

// statusReplacingRotationProvider replaces cluster status with its own health
// snapshot during Sync, as the MySQL provider does once converged.
type statusReplacingRotationProvider struct {
	rotationProvider
}

func (p *statusReplacingRotationProvider) Sync(ctx context.Context, rc *engine.Context) (engine.Result, error) {
	result, err := p.rotationProvider.Sync(ctx, rc)
	status, statusErr := p.Status(ctx, rc)
	if statusErr != nil {
		return result, statusErr
	}
	rc.Cluster.Status = status
	return result, err
}

func TestEncryptionRotationOutcomeSurvivesSyncStatusReplacement(t *testing.T) {
	p := &statusReplacingRotationProvider{rotationProvider: rotationProvider{fakeProvider: fakeProvider{calls: map[string]int{}, active: map[string]bool{}}}}
	m, st := newTestManager(t, p)
	m.opts.Namespaces = engine.StaticNamespaces{DefaultBackend: fake.New(fake.Options{})}
	provider := domain.KMSProvider{Name: "rotation-kms", Type: "rotation-test", Config: json.RawMessage(`{}`), Credential: []byte("rotation-credential")}
	if err := st.CreateKMSProvider(t.Context(), &provider); err != nil {
		t.Fatal(err)
	}
	c := &domain.Cluster{Name: "rotation", Spec: domain.ClusterSpec{Provider: "fake", Encryption: &domain.EncryptionSpec{Mode: encryption.ModeAutomatic, KMS: provider.Name, UID: "owner", AcknowledgeDataLoss: true}}, Status: domain.ClusterStatus{Phase: domain.PhaseReady}}
	entry := domain.KeyringEntry{ID: "owner-1", Owner: "owner", ClusterUID: "owner", KMS: provider.Name, Key: domain.KMSKeyIdentity{Name: "rotation/key", Version: 1}, KCV: "0011223344556677", Wrapped: []byte("wrapped"), CreatedAt: time.Now().UTC()}
	if err := st.CreateCluster(store.WithEncryptionCreate(t.Context(), []domain.KeyringEntry{entry}, ""), c); err != nil {
		t.Fatal(err)
	}
	op := &domain.Operation{ID: "rotation-sync", Cluster: c.Name, Kind: "encryption-rotate", Phase: domain.PhaseRunning, StartedAt: new(time.Now().UTC())}
	if err := st.EnqueueOperation(t.Context(), op); err != nil {
		t.Fatal(err)
	}
	rc := m.opts.Context
	rc.Cluster = c
	if _, err := m.runOperation(t.Context(), p, &rc, op); err != nil {
		t.Fatal(err)
	}
	if op.Phase != domain.PhaseSucceeded {
		t.Fatalf("rotation did not succeed: %+v", op)
	}
	for pass := range 2 {
		if _, err := m.reconcile(t.Context(), c.Ref()); err != nil {
			t.Fatal(err)
		}
		persisted, err := st.GetCluster(t.Context(), c.Ref())
		if err != nil {
			t.Fatal(err)
		}
		if persisted.Status.Encryption == nil || persisted.Status.Encryption.LastRotation == nil {
			t.Fatalf("pass %d: Sync status replacement dropped lastRotation", pass)
		}
		if rotation := persisted.Status.Encryption.LastRotation; rotation.OperationID != op.ID || rotation.Phase != string(domain.PhaseSucceeded) || rotation.Message != op.Message {
			t.Fatalf("pass %d: lastRotation=%+v", pass, rotation)
		}
		found := false
		for _, condition := range persisted.Status.Conditions {
			if condition.Type == encryption.ConditionKeyRotation {
				found = condition.Status == "False" && condition.Reason == string(domain.PhaseSucceeded) && condition.Message == op.Message
			}
		}
		if !found {
			t.Fatalf("pass %d: rotation condition missing: %+v", pass, persisted.Status.Conditions)
		}
	}
}
