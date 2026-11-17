// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package reconciler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/kms"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

type rotationKeystore struct{}

type rotationRewrapHookKey struct{}

func (rotationKeystore) Close() error { return nil }

func (rotationKeystore) Identity(context.Context) (kms.KeyIdentity, error) {
	return kms.KeyIdentity{Name: "rotation/key", Version: 2, Rotatable: true}, nil
}
func (rotationKeystore) Wrap(context.Context, []byte, []byte) ([]byte, error) {
	return nil, kms.ErrUnsupported
}
func (rotationKeystore) Unwrap(context.Context, []byte, []byte) ([]byte, error) {
	return nil, kms.ErrUnsupported
}
func (rotationKeystore) Rewrap(ctx context.Context, wrapped, aad []byte) ([]byte, error) {
	if hook, ok := ctx.Value(rotationRewrapHookKey{}).(func()); ok {
		hook()
	}
	return append(append([]byte(nil), wrapped...), 2), nil
}
func (rotationKeystore) Delegate(context.Context, []byte, []byte, time.Duration) (kms.Delegation, error) {
	return kms.Delegation{}, kms.ErrUnsupported
}
func init() {
	kms.Register(kms.Plugin{Type: "rotation-test", Description: "Rotation operation test plugin", Normalize: func(raw json.RawMessage) (json.RawMessage, error) { return raw, nil }, ValidateCredential: func([]byte) error { return nil }, Open: func(_ context.Context, _ json.RawMessage, credential []byte) (kms.Keystore, error) {
		if string(credential) != "rotation-credential" {
			return nil, kms.ErrDenied
		}
		return rotationKeystore{}, nil
	}, Redeem: func(context.Context, json.RawMessage, []byte, []byte) ([]byte, error) { return nil, kms.ErrUnsupported }})
}

type rotationProvider struct {
	fakeProvider
	calls  int
	fail   bool
	rotate func(context.Context, *engine.Context) error
}

func (p *rotationProvider) RotateEngineKeys(ctx context.Context, rc *engine.Context) error {
	p.calls++
	if p.rotate != nil {
		return p.rotate(ctx, rc)
	}
	if p.fail {
		return errors.New("engine-key rotation failed on member db2: Error 1290: server is running with super_read_only")
	}
	return nil
}
func TestEncryptionRotationAttempt(t *testing.T) {
	for _, tc := range []struct {
		name, mode                  string
		credential, fail, wantError bool
	}{
		{name: "automatic", mode: encryption.ModeAutomatic},
		{name: "manual", mode: encryption.ModeManual, credential: true},
		{name: "manual after restart", mode: encryption.ModeManual, wantError: true},
		{name: "engine rotation failure", mode: encryption.ModeAutomatic, fail: true, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &rotationProvider{fail: tc.fail}
			m, st := newTestManager(t, p)
			provider := domain.KMSProvider{Name: "test-kms", Type: "rotation-test", Config: json.RawMessage(`{}`), Credential: []byte("rotation-credential")}
			if err := st.CreateKMSProvider(t.Context(), &provider); err != nil {
				t.Fatal(err)
			}
			c := &domain.Cluster{Name: "encrypted", Spec: domain.ClusterSpec{Provider: "fake", Encryption: &domain.EncryptionSpec{Mode: tc.mode, KMS: provider.Name, UID: "owner", AcknowledgeDataLoss: true}}}
			entry := domain.KeyringEntry{ID: "owner-1", Owner: "owner", ClusterUID: "owner", KMS: provider.Name, Key: domain.KMSKeyIdentity{Name: "rotation/key", Version: 1}, KCV: "0011223344556677", Wrapped: []byte("wrapped"), CreatedAt: time.Now().UTC()}
			if err := st.CreateCluster(store.WithEncryptionCreate(t.Context(), []domain.KeyringEntry{entry}, ""), c); err != nil {
				t.Fatal(err)
			}
			op := &domain.Operation{ID: "rotation-op", Cluster: c.Name, Kind: "encryption-rotate", Phase: domain.PhaseRunning}
			if err := st.EnqueueOperation(t.Context(), op); err != nil {
				t.Fatal(err)
			}
			if tc.credential {
				engine.PutEncryptionRotationCredential(op.ID, []byte("rotation-credential"))
			}
			rc := m.opts.Context
			rc.Cluster = c
			result, err := m.rotateEncryption(t.Context(), p, &rc, op)
			if !result.Done || (err != nil) != tc.wantError {
				t.Fatalf("done=%v err=%v", result.Done, err)
			}
			if tc.fail && (err == nil || !strings.Contains(err.Error(), "rewrapped under key version 2") || !strings.Contains(err.Error(), "Error 1290")) {
				t.Fatal("partial success or native failure lost", err)
			}
			if tc.mode == encryption.ModeManual && !tc.credential {
				if !strings.Contains(err.Error(), "restart") {
					t.Fatal(err)
				}
				if p.calls != 0 {
					t.Fatal("engine rotation ran without credential")
				}
			} else {
				keys, keyErr := st.ListKeyring(t.Context(), "owner")
				if keyErr != nil || len(keys) != 1 || bytes.Equal(keys[0].Wrapped, entry.Wrapped) || keys[0].Key.Version != 2 {
					t.Fatal("rewrap not persisted", keyErr)
				}
				if p.calls != 1 {
					t.Fatal("engine rotation not invoked once", p.calls)
				}
			}
			if got := engine.TakeEncryptionRotationCredential(op.ID); len(got) != 0 {
				t.Fatal("credential survived operation attempt")
			}
			if c.Status.Encryption == nil || c.Status.Encryption.LastRotation == nil {
				t.Fatal("rotation outcome not projected")
			}
			wantPhase := "Succeeded"
			if tc.wantError {
				wantPhase = "Failed"
			}
			if c.Status.Encryption.LastRotation.Phase != wantPhase {
				t.Fatal("incorrect rotation outcome", c.Status.Encryption.LastRotation)
			}
			if err := st.UpdateClusterState(t.Context(), c); err != nil {
				t.Fatal(err)
			}
			persisted, err := st.GetCluster(t.Context(), c.Ref())
			if err != nil || persisted.Status.Encryption.LastRotation == nil {
				t.Fatal("rotation outcome not durable", err)
			}
		})
	}
}
