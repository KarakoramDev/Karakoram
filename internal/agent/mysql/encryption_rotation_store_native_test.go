//go:build integration

// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"encoding/base64"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/secrets"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

// Each member has its own adapter and broker cache. Only the production SQLite
// ciphertext store and the unlocked cluster key are shared, as in deployment.
type rotationNativeStore struct {
	db      *store.Store
	key     []byte
	mu      sync.Mutex
	written map[string]bool
	fetched map[string]bool
}

func newRotationNativeStore(t *testing.T, root string) *rotationNativeStore {
	t.Helper()
	sealer, err := secrets.New(strings.Repeat("r", 32))
	if err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(filepath.Join(root, "control-plane.db"), sealer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	crk, err := encryption.NewCRK()
	if err != nil {
		t.Fatal(err)
	}
	defer encryption.Zero(crk)
	// The native test starts already unlocked; a local fixture sealer stands in
	// for the external KMS, but engine-key persistence uses the real CP schema.
	wrapped, err := sealer.SealFor("native-entry", crk)
	if err != nil {
		t.Fatal(err)
	}
	provider := domain.KMSProvider{Name: "native-kms", Type: "vault", Config: []byte(`{}`)}
	if err = db.CreateKMSProvider(t.Context(), &provider); err != nil {
		t.Fatal(err)
	}
	entry := domain.KeyringEntry{Owner: "native-rotation", ID: "native-entry", ClusterUID: "native-rotation", KMS: provider.Name, KCV: encryption.KCV(crk), Wrapped: []byte(wrapped), Key: domain.KMSKeyIdentity{Name: "native-key", Version: 1}}
	if err = db.PutKeyringEntry(t.Context(), "", &entry); err != nil {
		t.Fatal(err)
	}
	key, err := encryption.Derive(crk, "native-rotation", encryption.PurposeKV)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { encryption.Zero(key) })
	return &rotationNativeStore{db: db, key: key}
}

func (s *rotationNativeStore) member() *rotationNativeStore {
	return &rotationNativeStore{db: s.db, key: s.key, written: map[string]bool{}, fetched: map[string]bool{}}
}

func (s *rotationNativeStore) Put(ctx context.Context, mount, path string, version int, cas *int, data []byte) (time.Time, error) {
	sealed, err := encryption.SealRecord(s.key, data, encryption.RecordAAD("native-rotation", "native-entry", mount, path, version))
	if err != nil {
		return time.Time{}, err
	}
	now := time.Now().UTC()
	err = s.db.PutEncryptionKV(ctx, "native-rotation", agentapi.EncryptionKVRecord{Mount: mount, Path: path, Version: version, Entry: "native-entry", Sealed: sealed, CreatedAt: now}, cas)
	var conflict *store.EncryptionConflictError
	if errors.As(err, &conflict) {
		err = keybroker.ErrConflict
	}
	if err == nil {
		s.mu.Lock()
		s.written[path] = true
		s.mu.Unlock()
	}
	return now, err
}

func (s *rotationNativeStore) Fetch(ctx context.Context, mount, path string) ([]keybroker.Version, error) {
	records, err := s.db.ListEncryptionKV(ctx, "native-rotation", mount, path)
	if err != nil {
		return nil, err
	}
	out := make([]keybroker.Version, 0, len(records))
	for _, r := range records {
		data, err := encryption.OpenRecord(s.key, r.Sealed, encryption.RecordAAD("native-rotation", r.Entry, mount, path, r.Version))
		if err != nil {
			for _, v := range out {
				encryption.Zero(v.Data)
			}
			return nil, err
		}
		out = append(out, keybroker.Version{Version: r.Version, Data: data, CreatedAt: r.CreatedAt, DeletedAt: r.DeletedAt})
	}
	if len(out) > 0 {
		s.mu.Lock()
		s.fetched[path] = true
		s.mu.Unlock()
	}
	return out, nil
}

func (s *rotationNativeStore) Delete(ctx context.Context, mount, path string, versions []int) error {
	return s.db.DeleteEncryptionKV(ctx, "native-rotation", mount, path, versions)
}

func (s *rotationNativeStore) List(ctx context.Context, mount string) ([]string, error) {
	records, err := s.db.ListEncryptionKV(ctx, "native-rotation", mount, "")
	if err != nil {
		return nil, err
	}
	paths := make([]string, 0)
	seen := map[string]bool{}
	for _, r := range records {
		if !seen[r.Path] {
			paths = append(paths, r.Path)
			seen[r.Path] = true
		}
	}
	return paths, nil
}

func (s *rotationNativeStore) innodbWrites() map[string]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	paths := map[string]bool{}
	for path := range s.written {
		id, err := base64.StdEncoding.DecodeString(path)
		if err == nil && strings.Contains(string(id), "INNODBKey-") {
			paths[path] = true
		}
	}
	return paths
}

func (s *rotationNativeStore) fetchedAny(paths map[string]bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for path := range paths {
		if s.fetched[path] {
			return true
		}
	}
	return false
}
