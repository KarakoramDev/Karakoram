// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package reconciler

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres"
	"github.com/KarakoramDev/Karakoram/internal/infra/fake"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

func rotationRestartFixture(t *testing.T, mode string) (*Manager, *store.Store, *rotationProvider, *domain.Cluster, *domain.Operation) {
	t.Helper()
	p := &rotationProvider{}
	m, st := newTestManager(t, p)
	m.opts.Namespaces = engine.StaticNamespaces{DefaultBackend: fake.New(fake.Options{})}
	provider := &domain.KMSProvider{Name: "rotation-kms", Type: "rotation-test", Config: json.RawMessage(`{}`), Credential: []byte("rotation-credential")}
	if err := st.CreateKMSProvider(t.Context(), provider); err != nil {
		t.Fatal(err)
	}
	c := &domain.Cluster{Name: "rotation", Spec: domain.ClusterSpec{Provider: "fake", Encryption: &domain.EncryptionSpec{Mode: mode, KMS: provider.Name, UID: "owner", AcknowledgeDataLoss: true}}, Status: domain.ClusterStatus{Phase: domain.PhaseReady}}
	entry := domain.KeyringEntry{ID: "owner-1", Owner: "owner", ClusterUID: "owner", KMS: provider.Name, Key: domain.KMSKeyIdentity{Name: "rotation/key", Version: 1}, KCV: "0011223344556677", Wrapped: []byte("wrapped"), CreatedAt: time.Now().UTC()}
	if err := st.CreateCluster(store.WithEncryptionCreate(t.Context(), []domain.KeyringEntry{entry}, ""), c); err != nil {
		t.Fatal(err)
	}
	op := &domain.Operation{ID: "rotation-restart", Cluster: c.Name, Kind: "encryption-rotate", Phase: domain.PhaseRunning, StartedAt: new(time.Now().UTC())}
	if err := st.EnqueueOperation(t.Context(), op); err != nil {
		t.Fatal(err)
	}
	if mode == encryption.ModeManual {
		engine.PutEncryptionRotationCredential(op.ID, []byte("rotation-credential"))
	}
	t.Cleanup(func() { engine.TakeEncryptionRotationCredential(op.ID) })
	return m, st, p, c, op
}

func TestEncryptionRotationInterruptedAttemptNeverReplays(t *testing.T) {
	for _, mode := range []string{encryption.ModeAutomatic, encryption.ModeManual} {
		for _, stage := range []string{"rewrap started", "rewrap committed", "member 1 completed", "completion persistence failed"} {
			t.Run(mode+"/"+stage, func(t *testing.T) {
				m, st, p, c, op := rotationRestartFixture(t, mode)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				rewraps, members := 0, 0
				ctx = context.WithValue(ctx, rotationRewrapHookKey{}, func() {
					rewraps++
					durable, err := st.GetOperation(t.Context(), op.ID)
					if err != nil {
						t.Fatal(err)
					}
					var cp encryptionRotationCheckpoint
					if err := json.Unmarshal(durable.Checkpoint, &cp); err != nil || !cp.AttemptConsumed || durable.Phase != domain.PhaseRunning {
						t.Fatalf("side effect without durable latch: %+v %v", durable, err)
					}
					stored, err := st.GetCluster(t.Context(), c.Ref())
					if err != nil || stored.Status.Encryption.LastRotation.Phase != "Running" {
						t.Fatalf("running status not atomically persisted: %+v %v", stored, err)
					}
					if stage == "rewrap started" {
						panic("simulated interruption")
					}
				})
				p.rotate = func(ctx context.Context, rc *engine.Context) error {
					if stage == "rewrap committed" {
						panic("simulated interruption")
					}
					members++
					if err := rc.RotationProgress(ctx, "db1"); err != nil {
						return err
					}
					if stage == "member 1 completed" {
						panic("simulated interruption")
					}
					cancel() // The native call succeeded, but completion cannot be persisted.
					return nil
				}
				rc := m.opts.Context
				rc.Cluster = c
				interrupted := false
				func() {
					defer func() {
						if r := recover(); r != nil {
							if r != "simulated interruption" {
								panic(r)
							}
							interrupted = true
						}
					}()
					_, err := m.runOperation(ctx, p, &rc, op)
					if stage != "completion persistence failed" || err == nil {
						t.Fatalf("expected interruption or completion persistence error, got %v", err)
					}
				}()
				if stage != "completion persistence failed" && !interrupted {
					t.Fatal("interruption was not exercised")
				}
				// Reload only persisted state into a fresh manager, not the mutated attempt.
				restarted, err := New(m.opts)
				if err != nil {
					t.Fatal(err)
				}
				durable, err := st.GetOperation(t.Context(), op.ID)
				if err != nil || durable.Phase != domain.PhaseRunning {
					t.Fatalf("expected unfinished durable operation: %+v %v", durable, err)
				}
				if stage == "completion persistence failed" {
					// An exhausted deadline must not replace the partial-result
					// diagnostic when the consumed attempt is recovered.
					durable.Elapsed = 3 * time.Hour
					if err := st.UpdateOperation(t.Context(), durable); err != nil {
						t.Fatal(err)
					}
				}
				stored, err := st.GetCluster(t.Context(), c.Ref())
				if err != nil {
					t.Fatal(err)
				}
				before, err := st.ListKeyring(t.Context(), "owner")
				if err != nil {
					t.Fatal(err)
				}
				calls := p.calls
				rc = restarted.opts.Context
				rc.Cluster = stored
				if _, err := restarted.runOperation(context.WithoutCancel(ctx), p, &rc, durable); err != nil {
					t.Fatal(err)
				}
				after, err := st.ListKeyring(t.Context(), "owner")
				if err != nil {
					t.Fatal(err)
				}
				if rewraps != 1 || p.calls != calls || !bytes.Equal(before[0].Wrapped, after[0].Wrapped) {
					t.Fatalf("replayed side effect: rewraps=%d native=%d/%d", rewraps, p.calls, calls)
				}
				finished, err := st.GetOperation(t.Context(), op.ID)
				if err != nil || finished.Phase != domain.PhaseFailed || finished.CompletedAt == nil {
					t.Fatalf("not terminal: %+v %v", finished, err)
				}
				for _, phrase := range []string{"previous attempt was interrupted", "outcome may be partial"} {
					if !strings.Contains(finished.Message, phrase) {
						t.Fatal(finished.Message)
					}
				}
				if stage != "rewrap started" && !strings.Contains(finished.Message, "key version 2 (1 entries committed)") {
					t.Fatal("lost committed rewrap diagnostic:", finished.Message)
				}
				if members > 0 && !strings.Contains(finished.Message, "completed on members: db1") {
					t.Fatal("lost completed member diagnostic:", finished.Message)
				}
				if strings.Contains(finished.Message, "credential is unavailable") {
					t.Fatal("missing credential hid interrupted outcome:", finished.Message)
				}
				finalCluster, err := st.GetCluster(t.Context(), c.Ref())
				if err != nil || finalCluster.Status.Encryption.LastRotation.Phase != "Failed" || finalCluster.Status.Encryption.LastRotation.Message != finished.Message {
					t.Fatalf("lost rotation status: %+v %v", finalCluster, err)
				}
				found := false
				for _, condition := range finalCluster.Status.Conditions {
					if condition.Type == "EncryptionKeyRotation" {
						found = true
						if condition.Status != "False" || condition.Reason != "Failed" || condition.Message != finished.Message {
							t.Fatalf("incorrect terminal rotation condition: %+v", condition)
						}
					}
				}
				if !found {
					t.Fatal("terminal rotation condition missing")
				}
			})
		}
	}
}

func TestEncryptionRotationCheckpointFailurePreventsSideEffects(t *testing.T) {
	m, st, p, c, op := rotationRestartFixture(t, encryption.ModeAutomatic)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	rc := m.opts.Context
	rc.Cluster = c
	result, err := m.rotateEncryption(ctx, p, &rc, op)
	if err == nil || !result.Done || p.calls != 0 {
		t.Fatalf("result=%+v calls=%d err=%v", result, p.calls, err)
	}
	entries, err := st.ListKeyring(t.Context(), "owner")
	if err != nil || entries[0].Key.Version != 1 {
		t.Fatalf("rewrapped despite checkpoint failure: %+v %v", entries, err)
	}
	durable, err := st.GetOperation(t.Context(), op.ID)
	if err != nil || len(durable.Checkpoint) != 0 {
		t.Fatalf("checkpoint unexpectedly committed: %+v %v", durable, err)
	}
}

func TestEncryptionRotationPostgresStillSucceeds(t *testing.T) {
	m, st, p, c, op := rotationRestartFixture(t, encryption.ModeAutomatic)
	rotations := 0
	agent := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/postgres/status":
			_, _ = w.Write([]byte(`{"running":true,"role":"standalone"}`))
		case "/v1/postgres/encryption-rotate":
			rotations++
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Errorf("unexpected agent request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(agent.Close)
	c.Internal = json.RawMessage(`{"postgres":{"topology":"single","members":[{"name":"pg1","role":"data","stage":"active"}]}}`)
	m.opts.Context.Agents = cleanupAgentDialer{agent.URL, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: agent.Certificate().Raw})}
	native := postgres.New(postgres.Options{})
	p.rotate = native.RotateEngineKeys
	rc := m.opts.Context
	rc.Cluster = c
	if _, err := m.runOperation(t.Context(), p, &rc, op); err != nil {
		t.Fatal(err)
	}
	durable, err := st.GetOperation(t.Context(), op.ID)
	if err != nil || durable.Phase != domain.PhaseSucceeded || rotations != 1 {
		t.Fatalf("PostgreSQL rotation failed: %+v calls=%d err=%v", durable, rotations, err)
	}
	entries, err := st.ListKeyring(t.Context(), "owner")
	if err != nil || entries[0].Key.Version != 2 {
		t.Fatalf("PostgreSQL rewrap failed: %+v %v", entries, err)
	}
}
