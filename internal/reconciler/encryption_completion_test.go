// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package reconciler

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/infra/fake"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

func TestEncryptionRotationCompletionPersistsOutcome(t *testing.T) {
	for _, outcome := range []string{"success", "engine failure", "credential unavailable"} {
		t.Run(outcome, func(t *testing.T) {
			p := &rotationProvider{fail: outcome == "engine failure"}
			m, st := newTestManager(t, p)
			m.opts.Namespaces = engine.StaticNamespaces{DefaultBackend: fake.New(fake.Options{})}
			provider := domain.KMSProvider{Name: "rotation-kms", Type: "rotation-test", Config: json.RawMessage(`{}`), Credential: []byte("rotation-credential")}
			if err := st.CreateKMSProvider(t.Context(), &provider); err != nil {
				t.Fatal(err)
			}
			mode := encryption.ModeAutomatic
			if outcome == "credential unavailable" {
				mode = encryption.ModeManual
			}
			c := &domain.Cluster{Name: "rotation", Spec: domain.ClusterSpec{Provider: "fake", Encryption: &domain.EncryptionSpec{Mode: mode, KMS: provider.Name, UID: "owner", AcknowledgeDataLoss: true}}, Status: domain.ClusterStatus{Phase: domain.PhaseReady}}
			entry := domain.KeyringEntry{ID: "owner-1", Owner: "owner", ClusterUID: "owner", KMS: provider.Name, Key: domain.KMSKeyIdentity{Name: "rotation/key", Version: 1}, KCV: "0011223344556677", Wrapped: []byte("wrapped"), CreatedAt: time.Now().UTC()}
			if err := st.CreateCluster(store.WithEncryptionCreate(t.Context(), []domain.KeyringEntry{entry}, ""), c); err != nil {
				t.Fatal(err)
			}
			op := &domain.Operation{ID: "rotation-completion", Cluster: c.Name, Kind: "encryption-rotate", Phase: domain.PhaseRunning, StartedAt: new(time.Now().UTC())}
			if err := st.EnqueueOperation(t.Context(), op); err != nil {
				t.Fatal(err)
			}
			rc := m.opts.Context
			rc.Cluster = c
			if _, err := m.runOperation(t.Context(), p, &rc, op); err != nil {
				t.Fatal(err)
			}
			persisted, err := st.GetCluster(t.Context(), c.Ref())
			if err != nil {
				t.Fatal(err)
			}
			if persisted.Status.Encryption == nil || persisted.Status.Encryption.LastRotation == nil {
				t.Fatal("completed operation lost lastRotation")
			}
			rotation := persisted.Status.Encryption.LastRotation
			want := domain.PhaseSucceeded
			if outcome != "success" {
				want = domain.PhaseFailed
			}
			if rotation.Phase != string(want) || op.Phase != want || rotation.Message != op.Message {
				t.Fatalf("outcome=%+v operation=%+v", rotation, op)
			}
			if outcome == "engine failure" && (!strings.Contains(rotation.Message, "rewrapped under key version 2") || !strings.Contains(rotation.Message, "Error 1290")) {
				t.Fatal(rotation.Message)
			}
			if outcome == "credential unavailable" && strings.Contains(rotation.Message, "rewrapped") {
				t.Fatal("reported an uncommitted rewrap")
			}
		})
	}
}
