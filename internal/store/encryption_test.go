// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package store

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
)

func encryptionFixture(t *testing.T) (*Store, domain.KeyringEntry) {
	t.Helper()
	s, _ := testStore(t)
	ctx := context.Background()
	p := domain.KMSProvider{Name: "vault-main", Type: "vault", Config: []byte(`{"address":"https://kms.example"}`), Credential: []byte("synthetic-credential")}
	if err := s.CreateKMSProvider(ctx, &p); err != nil {
		t.Fatal(err)
	}
	e := domain.KeyringEntry{ID: "source-1", ClusterUID: "source", Owner: "source", KMS: p.Name, KCV: "1234567890abcdef", Wrapped: []byte("wrapped-source"), Key: domain.KMSKeyIdentity{Name: "root", Version: 1}}
	if err := s.PutKeyringEntry(ctx, "", &e); err != nil {
		t.Fatal(err)
	}
	return s, e
}

func TestKMSProviderSealingAndCRUD(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	p := domain.KMSProvider{Name: "vault-main", Type: "vault", Config: []byte(`{}`), Credential: []byte("synthetic-credential")}
	if err := s.CreateKMSProvider(ctx, &p); err != nil {
		t.Fatal(err)
	}
	var data []byte
	var sealed string
	if err := s.reader.QueryRowContext(ctx, "SELECT data,secret FROM records WHERE kind='kms-provider'").Scan(&data, &sealed); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, p.Credential) || bytes.Contains([]byte(sealed), p.Credential) || sealed == "" {
		t.Fatal("credential was not separated and sealed")
	}
	var wrong []byte
	if err := s.unseal(storageAAD("", p.Name), sealed, &wrong); err == nil {
		t.Fatal("storage AAD accepted KMS credential")
	}
	got, err := s.GetKMSProvider(ctx, "", p.Name)
	if err != nil || !bytes.Equal(got.Credential, p.Credential) || !got.CredentialConfigured {
		t.Fatal("credential roundtrip", err)
	}
	providers, err := s.ListKMSProviders(ctx, "")
	if err != nil || len(providers) != 1 || providers[0].Credential != nil || !providers[0].CredentialConfigured {
		t.Fatal("list leaks credential", err)
	}
	got.Credential = nil
	got.Description = "updated"
	if err = s.UpdateKMSProvider(ctx, got); err != nil {
		t.Fatal(err)
	}
	if !got.CredentialConfigured {
		t.Fatal("omitted credential lost presence flag")
	}
	got, err = s.GetKMSProvider(ctx, "", p.Name)
	if err != nil || !bytes.Equal(got.Credential, p.Credential) {
		t.Fatal("omitted credential lost", err)
	}
	key := &domain.KMSKeyIdentity{Name: "root", Version: 2}
	now := time.Now().UTC()
	if err = s.RecordKMSVerification(ctx, "", p.Name, key, now, ""); err != nil {
		t.Fatal(err)
	}
	got, err = s.GetKMSProvider(ctx, "", p.Name)
	if err != nil || got.Key.Version != 2 || !got.VerifiedAt.Equal(now) {
		t.Fatal("verification missing", err)
	}
	got.Credential = []byte{}
	if err = s.UpdateKMSProvider(ctx, got); err != nil {
		t.Fatal(err)
	}
	if got.CredentialConfigured {
		t.Fatal("clear retained presence flag")
	}
	got, err = s.GetKMSProvider(ctx, "", p.Name)
	if err != nil || len(got.Credential) != 0 || got.CredentialConfigured {
		t.Fatal("clear failed", err)
	}
	providers, err = s.ListKMSProviders(ctx, "")
	if err != nil || len(providers) != 1 || providers[0].CredentialConfigured {
		t.Fatal("list retained cleared presence flag", err)
	}
	if err = s.DeleteKMSProvider(ctx, "", p.Name); err != nil {
		t.Fatal(err)
	}
	if _, err = s.GetKMSProvider(ctx, "", p.Name); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}

func TestEncryptionKVConcurrentCASAndTombstones(t *testing.T) {
	s, e := encryptionFixture(t)
	ctx := context.Background()
	zero := 0
	r := agentapi.EncryptionKVRecord{Mount: "karakoram", Path: "engine/key", Version: 1, Entry: e.ID, Sealed: []byte("sealed")}
	var wg sync.WaitGroup
	results := make(chan error, 12)
	for range 12 {
		wg.Go(func() { results <- s.PutEncryptionKV(ctx, e.Owner, r, &zero) })
	}
	wg.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
		} else {
			var conflict *EncryptionConflictError
			if !errors.As(err, &conflict) || !errors.Is(err, ErrConflict) {
				t.Fatalf("untyped conflict: %v", err)
			}
		}
	}
	if successes != 1 {
		t.Fatalf("successful writers = %d", successes)
	}
	r.Version = 2
	if err := s.PutEncryptionKV(ctx, e.Owner, r, &zero); !errors.Is(err, ErrConflict) {
		t.Fatal("stale CAS accepted", err)
	}
	one := 1
	if err := s.PutEncryptionKV(ctx, e.Owner, r, &one); err != nil {
		t.Fatal(err)
	}
	r.Version = 4
	if err := s.PutEncryptionKV(ctx, e.Owner, r, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("version gap accepted", err)
	}
	if err := s.DeleteEncryptionKV(ctx, e.Owner, r.Mount, r.Path, nil); err != nil {
		t.Fatal(err)
	}
	rows, err := s.ListEncryptionKV(ctx, e.Owner, r.Mount, r.Path)
	if err != nil || len(rows) != 2 || rows[0].DeletedAt != nil || rows[1].DeletedAt == nil {
		t.Fatal("latest tombstone failed", err)
	}
	deleted := *rows[1].DeletedAt
	if err = s.DeleteEncryptionKV(ctx, e.Owner, r.Mount, r.Path, []int{1, 2}); err != nil {
		t.Fatal(err)
	}
	rows, err = s.ListEncryptionKV(ctx, e.Owner, "", "")
	if err != nil || len(rows) != 2 || rows[0].DeletedAt == nil || !rows[1].DeletedAt.Equal(deleted) {
		t.Fatal("tombstones erased or rewritten", err)
	}
	r.Version = 3
	if err = s.PutEncryptionKV(ctx, e.Owner, r, nil); err != nil {
		t.Fatal("tombstone must not reset version", err)
	}
}

func TestEncryptionImportRewrapAndReferences(t *testing.T) {
	s, e := encryptionFixture(t)
	ctx := context.Background()
	r := agentapi.EncryptionKVRecord{Mount: "karakoram", Path: "engine/key", Version: 1, Entry: e.ID, Sealed: []byte("sealed-source")}
	if err := s.PutEncryptionKV(ctx, e.Owner, r, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteEncryptionKV(ctx, e.Owner, r.Mount, r.Path, nil); err != nil {
		t.Fatal(err)
	}
	source, err := s.ListEncryptionKV(ctx, e.Owner, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ImportEncryption(ctx, "target", e.Owner); err != nil {
		t.Fatal(err)
	}
	imported, err := s.ListEncryptionKV(ctx, "target", "", "")
	if err != nil || !reflect.DeepEqual(source, imported) {
		t.Fatal("import changed ciphertext/AAD/tombstones", err)
	}
	entries, err := s.ListKeyring(ctx, "target")
	if err != nil || len(entries) != 1 || entries[0].ID != e.ID || entries[0].ClusterUID != e.ClusterUID || !entries[0].Imported || !bytes.Equal(entries[0].Wrapped, e.Wrapped) {
		t.Fatal("import changed key identity", err)
	}
	if err = s.ImportEncryption(ctx, "target", e.Owner); !errors.Is(err, ErrConflict) {
		t.Fatal("duplicate import accepted", err)
	}
	if err = s.DeleteKMSProvider(ctx, "", e.KMS); !errors.Is(err, ErrKMSProviderReferenced) {
		t.Fatal("referenced provider deleted", err)
	}
	p, err := s.GetKMSProvider(ctx, "", e.KMS)
	if err != nil {
		t.Fatal(err)
	}
	p.Config = []byte(`{"address":"https://changed.example"}`)
	if err = s.UpdateKMSProvider(ctx, p); !errors.Is(err, ErrKMSProviderReferenced) {
		t.Fatal("referenced config changed", err)
	}
	now := time.Now().UTC()
	key := e.Key
	key.Version = 2
	if err = rewrapKeyringEntry(ctx, s.writer, "target", e.ID, e.Wrapped, []byte("new-wrap"), key, now); err != nil {
		t.Fatal(err)
	}
	if err = rewrapKeyringEntry(ctx, s.writer, "target", e.ID, e.Wrapped, []byte("stale-wrap"), key, now); !errors.Is(err, ErrConflict) {
		t.Fatal("stale rewrap accepted", err)
	}
	originals, err := s.ListKeyring(ctx, e.Owner)
	if err != nil || !bytes.Equal(originals[0].Wrapped, e.Wrapped) {
		t.Fatal("rewrap mutated original owner", err)
	}
	owner, err := s.FindEncryptionOwner(ctx, "", e.ID)
	if err != nil || owner != e.Owner {
		t.Fatal("retained source lookup", err)
	}
}

func TestEncryptionAtomicClusterCreateAndRetention(t *testing.T) {
	for _, withSecrets := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "secrets"}[withSecrets], func(t *testing.T) {
			s, e := encryptionFixture(t)
			ctx := context.Background()
			active := e
			active.ID = "target-1"
			active.Owner = "target"
			active.ClusterUID = "target"
			c := domain.Cluster{Name: "encrypted", Spec: domain.ClusterSpec{Provider: "psmdb", Encryption: &domain.EncryptionSpec{UID: "target", KMS: e.KMS, Mode: "automatic"}}}
			create := func(ctx context.Context) error {
				if withSecrets {
					return s.CreateClusterWithSecrets(ctx, &c, map[string][]byte{"fixture": []byte("synthetic")})
				}
				return s.CreateCluster(ctx, &c)
			}
			if err := create(WithEncryptionCreate(ctx, []domain.KeyringEntry{active}, "missing-source")); !errors.Is(err, ErrNotFound) {
				t.Fatal(err)
			}
			if _, err := s.GetCluster(ctx, domain.ParseClusterKey(c.Name)); !errors.Is(err, ErrNotFound) {
				t.Fatal("failed staging committed cluster", err)
			}
			entries, err := s.ListKeyring(ctx, "target")
			if err != nil || len(entries) != 0 {
				t.Fatal("failed staging committed root", err)
			}
			if err = create(WithEncryptionCreate(ctx, []domain.KeyringEntry{active}, e.Owner)); err != nil {
				t.Fatal(err)
			}
			cfg, err := s.MemberEncryption(ctx, &c)
			if err != nil || cfg.Active != active.ID || len(cfg.Keyring) != 2 {
				t.Fatal("member config", err)
			}
			if err = s.DeleteCluster(ctx, c.Ref()); err != nil {
				t.Fatal(err)
			}
			entries, err = s.ListKeyring(ctx, "target")
			if err != nil || len(entries) != 2 {
				t.Fatal("cluster deletion erased retained encryption", err)
			}
			if err = s.DeleteKMSProvider(ctx, "", e.KMS); !errors.Is(err, ErrKMSProviderReferenced) {
				t.Fatal("retained reference lost", err)
			}
		})
	}
}

func TestEncryptionMigrationExistingDatabase(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	c := domain.Cluster{Name: "existing", Spec: domain.ClusterSpec{Provider: "psmdb"}}
	if err := s.CreateCluster(ctx, &c); err != nil {
		t.Fatal(err)
	}
	// Reconstruct the pre-encryption schema without discarding existing desired state.
	if _, err := s.writer.ExecContext(ctx, "DROP TABLE encryption_kv; DROP TABLE encryption_keyring; DELETE FROM schema_migrations WHERE name='018_encryption.sql'"); err != nil {
		t.Fatal(err)
	}
	if err := s.migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetCluster(ctx, c.Ref()); err != nil {
		t.Fatal("migration lost cluster", err)
	}
	if rows, err := s.ListKeyring(ctx, "owner"); err != nil || len(rows) != 0 {
		t.Fatal("keyring migration", err)
	}
	if rows, err := s.ListEncryptionKV(ctx, "owner", "", ""); err != nil || len(rows) != 0 {
		t.Fatal("KV migration", err)
	}
	if err := s.migrate(ctx); err != nil {
		t.Fatal("migration not repeatable", err)
	}
}

func TestEncryptionCreateFencesProviderEscrow(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	p := domain.KMSProvider{Name: "vault-main", Type: "vault", Config: []byte(`{}`)}
	if err := s.CreateKMSProvider(ctx, &p); err != nil {
		t.Fatal(err)
	}
	snapshot := WithEncryptionProvider(ctx, &p)
	p.Config = []byte(`{"address":"https://changed.example"}`)
	if err := s.UpdateKMSProvider(ctx, &p); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordKMSVerification(snapshot, "", p.Name, &domain.KMSKeyIdentity{Name: "stale"}, time.Now().UTC(), ""); !errors.Is(err, ErrConflict) {
		t.Fatal("stale verification accepted for changed provider", err)
	}
	e := domain.KeyringEntry{ID: "target-1", ClusterUID: "target", Owner: "target", KMS: p.Name, Wrapped: []byte("wrapped")}
	c := domain.Cluster{Name: "encrypted", Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{UID: "target", KMS: p.Name}}}
	if err := s.CreateCluster(WithEncryptionCreate(snapshot, []domain.KeyringEntry{e}, ""), &c); !errors.Is(err, ErrConflict) {
		t.Fatal("changed provider accepted after escrow", err)
	}
	if _, err := s.GetCluster(ctx, c.Ref()); !errors.Is(err, ErrNotFound) {
		t.Fatal("provider conflict committed cluster", err)
	}
	if entries, err := s.ListKeyring(ctx, e.Owner); err != nil || len(entries) != 0 {
		t.Fatal("provider conflict committed keyring", err)
	}
	current, err := s.GetKMSProvider(ctx, "", p.Name)
	if err != nil {
		t.Fatal(err)
	}
	fresh := WithEncryptionProvider(ctx, current)
	if err = s.RecordKMSVerification(fresh, "", p.Name, &domain.KMSKeyIdentity{Name: "current"}, time.Now().UTC(), ""); err != nil {
		t.Fatal("current verification refused", err)
	}
	if err = s.CreateCluster(WithEncryptionCreate(fresh, []domain.KeyringEntry{e}, ""), &c); err != nil {
		t.Fatal("current escrow refused", err)
	}
}

func TestRestoreEncryptionCatalogueUsesBackupBoundary(t *testing.T) {
	s, entry := encryptionFixture(t)
	ctx := t.Context()
	completed := time.Now().UTC()
	record := agentapi.EncryptionKVRecord{Mount: "karakoram", Path: "master", Version: 1, Entry: entry.ID, Sealed: []byte("original-ciphertext"), CreatedAt: completed.Add(-time.Second)}
	if err := s.PutEncryptionKV(ctx, entry.Owner, record, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteEncryptionKV(ctx, entry.Owner, record.Mount, record.Path, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.ImportEncryption(ctx, "target", entry.Owner); err != nil {
		t.Fatal(err)
	}
	check := func(want bool) {
		t.Helper()
		got, err := s.HasEncryptionRecords(ctx, "target", entry.Owner, entry.ID, completed)
		if err != nil || got != want {
			t.Fatalf("restore catalogue complete=%t want=%t: %v", got, want, err)
		}
	}
	check(true)
	record.Version = 2
	record.CreatedAt = completed.Add(time.Second)
	record.Sealed = []byte("rotated-ciphertext")
	if err := s.PutEncryptionKV(ctx, entry.Owner, record, nil); err != nil {
		t.Fatal(err)
	}
	later := domain.KeyringEntry{ID: "later-1", Owner: entry.Owner, ClusterUID: "later", KMS: entry.KMS, Wrapped: []byte("later-wrapped"), CreatedAt: completed.Add(time.Second)}
	if err := s.PutKeyringEntry(ctx, "", &later); err != nil {
		t.Fatal(err)
	}
	laterRecord := agentapi.EncryptionKVRecord{Mount: "karakoram", Path: "later-key", Version: 1, Entry: later.ID, Sealed: []byte("later-ciphertext"), CreatedAt: completed.Add(time.Second)}
	if err := s.PutEncryptionKV(ctx, entry.Owner, laterRecord, nil); err != nil {
		t.Fatal(err)
	}
	check(true)
	record.Path, record.Version = "historical-key", 1
	record.CreatedAt = completed.Add(-time.Second)
	if err := s.PutEncryptionKV(ctx, entry.Owner, record, nil); err != nil {
		t.Fatal(err)
	}
	check(false)
	if err := s.PutEncryptionKV(ctx, "target", record, nil); err != nil {
		t.Fatal(err)
	}
	check(true)
}
