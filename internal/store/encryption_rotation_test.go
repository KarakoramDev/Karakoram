// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package store

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/domain"
)

func TestRotationRewrapAndCheckpointCommitTogether(t *testing.T) {
	s, entry := encryptionFixture(t)
	c := &domain.Cluster{Name: "rotation", Spec: domain.ClusterSpec{Provider: "fake"}}
	if err := s.CreateCluster(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	op := &domain.Operation{ID: "rotation", Cluster: c.Name, Kind: "encryption-rotate", Phase: domain.PhaseRunning, Checkpoint: json.RawMessage(`{"attemptConsumed":true}`)}
	if err := s.EnqueueOperation(t.Context(), op); err != nil {
		t.Fatal(err)
	}
	key := entry.Key
	key.Version = 2
	wrapped := []byte("new-wrapped")
	op.Checkpoint = json.RawMessage(`{"attemptConsumed":true,"keyVersion":2,"rewrapped":1}`)
	// Interrupt precisely after the keyring UPDATE, when the checkpoint UPDATE
	// can see that publication inside the transaction. Neither may survive alone.
	if _, err := s.writer.ExecContext(t.Context(), `CREATE TRIGGER interrupt_rotation_progress BEFORE UPDATE ON records
 WHEN OLD.kind='operation' AND OLD.key='rotation'
 AND (SELECT CAST(key_json AS TEXT) FROM encryption_keyring WHERE owner='source' AND id='source-1') LIKE '%"version":2%'
 BEGIN SELECT RAISE(ABORT, 'interrupted between keyring and checkpoint publication'); END`); err != nil {
		t.Fatal(err)
	}
	err := s.RewrapKeyringEntryAndOperation(t.Context(), entry, wrapped, key, time.Now().UTC(), op, c)
	if err == nil || !strings.Contains(err.Error(), "interrupted between") {
		t.Fatalf("did not exercise publication boundary: %v", err)
	}
	entries, err := s.ListKeyring(t.Context(), entry.Owner)
	if err != nil || len(entries) != 1 || entries[0].Key.Version != 1 || !bytes.Equal(entries[0].Wrapped, entry.Wrapped) {
		t.Fatalf("keyring escaped failed checkpoint transaction: %+v %v", entries, err)
	}
	durable, err := s.GetOperation(t.Context(), op.ID)
	if err != nil || string(durable.Checkpoint) != `{"attemptConsumed":true}` {
		t.Fatalf("progress escaped failed transaction: %+v %v", durable, err)
	}
	if _, err := s.writer.ExecContext(t.Context(), "DROP TRIGGER interrupt_rotation_progress"); err != nil {
		t.Fatal(err)
	}
	if err := s.RewrapKeyringEntryAndOperation(t.Context(), entry, wrapped, key, time.Now().UTC(), op, c); err != nil {
		t.Fatal(err)
	}
	entries, err = s.ListKeyring(t.Context(), entry.Owner)
	if err != nil || entries[0].Key.Version != 2 || !bytes.Equal(entries[0].Wrapped, wrapped) {
		t.Fatalf("keyring did not commit: %+v %v", entries, err)
	}
	durable, err = s.GetOperation(t.Context(), op.ID)
	if err != nil || string(durable.Checkpoint) != string(op.Checkpoint) {
		t.Fatalf("checkpoint did not commit with keyring: %+v %v", durable, err)
	}
}
