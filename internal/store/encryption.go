// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
)

// ErrKMSProviderReferenced protects live and retained keyrings from losing their KMS.
var ErrKMSProviderReferenced = errors.New("kms provider is referenced by a keyring")

// EncryptionConflictError identifies a stale version, CAS, or rewrap snapshot.
type EncryptionConflictError struct{}

func (*EncryptionConflictError) Error() string { return "encryption version conflict" }
func (*EncryptionConflictError) Unwrap() error { return ErrConflict }

func kmsProviderAAD(namespace, name string) string {
	return "karakoram/kms-provider/v1/" + domain.NormalizedNamespace(namespace) + "/" + name
}

// CreateKMSProvider stores public configuration separately from a sealed credential.
// Configuration normalization is the plugin-owning caller's responsibility.
func (s *Store) CreateKMSProvider(ctx context.Context, v *domain.KMSProvider) error {
	v.Namespace = domain.NormalizedNamespace(v.Namespace)
	v.UsedBy = []string{}
	if err := domain.ValidateNamespaceName(v.Namespace); err != nil {
		return err
	}
	if err := ValidateBackupStorageName(v.Name); err != nil {
		return err
	}
	if v.Type == "" || !json.Valid(v.Config) {
		return ErrInvalid
	}
	sealed := ""
	var err error
	if len(v.Credential) != 0 {
		sealed, err = s.seal(kmsProviderAAD(v.Namespace, v.Name), v.Credential)
		if err != nil {
			return err
		}
	}
	v.CredentialConfigured = sealed != ""
	v.CreatedAt = time.Now().UTC()
	v.UpdatedAt = v.CreatedAt
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = namespaceForInsert(ctx, tx, v.Namespace); err != nil {
		return err
	}
	if err = put(ctx, tx, "kms-provider", namespaceScope(v.Namespace), v.Name, v, sealed, "", "", true); err != nil {
		return err
	}
	return tx.Commit()
}

// UpdateKMSProvider retains an omitted (nil) credential; a nonnil empty value clears it.
// A referenced provider's type and public configuration are immutable.
func (s *Store) UpdateKMSProvider(ctx context.Context, v *domain.KMSProvider) error {
	v.Namespace = domain.NormalizedNamespace(v.Namespace)
	if v.Type == "" || !json.Valid(v.Config) {
		return ErrInvalid
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var data []byte
	var sealed string
	if err = tx.QueryRowContext(ctx, "SELECT data,secret FROM records WHERE kind='kms-provider' AND scope=? AND key=?", namespaceScope(v.Namespace), v.Name).Scan(&data, &sealed); err != nil {
		return typed(err)
	}
	var old domain.KMSProvider
	if err = json.Unmarshal(data, &old); err != nil {
		return err
	}
	changed := old.Type != v.Type || !bytes.Equal(old.Config, v.Config)
	if changed {
		if err = refuseKMSReferences(ctx, tx, v.Namespace, v.Name); err != nil {
			return err
		}
		v.Key = nil
		v.VerifiedAt = nil
		v.VerifyError = ""
	} else {
		v.Key = old.Key
		v.VerifiedAt = old.VerifiedAt
		v.VerifyError = old.VerifyError
	}
	if v.Credential != nil {
		sealed = ""
		if len(v.Credential) > 0 {
			sealed, err = s.seal(kmsProviderAAD(v.Namespace, v.Name), v.Credential)
			if err != nil {
				return err
			}
		}
		v.Key = nil
		v.VerifiedAt = nil
		v.VerifyError = ""
	}
	v.CredentialConfigured = sealed != ""
	v.CreatedAt = old.CreatedAt
	v.UpdatedAt = time.Now().UTC()
	if err = put(ctx, tx, "kms-provider", namespaceScope(v.Namespace), v.Name, v, sealed, "", "", false); err != nil {
		return err
	}
	return tx.Commit()
}

// GetKMSProvider opens the credential for trusted internal callers only.
func (s *Store) GetKMSProvider(ctx context.Context, namespace, name string) (*domain.KMSProvider, error) {
	var v domain.KMSProvider
	sealed, _, err := s.get(ctx, "kms-provider", namespaceScope(namespace), name, &v)
	if err != nil {
		return nil, err
	}
	v.CredentialConfigured = sealed != ""
	if sealed != "" {
		if err = s.unseal(kmsProviderAAD(namespace, name), sealed, &v.Credential); err != nil {
			return nil, err
		}
	}
	v.UsedBy, err = s.KMSProviderUsedBy(ctx, namespace, name)
	if err != nil {
		clear(v.Credential)
		return nil, err
	}
	return &v, nil
}

// ListKMSProviders never opens credentials. Empty namespace lists all namespaces.
func (s *Store) ListKMSProviders(ctx context.Context, namespace string) ([]domain.KMSProvider, error) {
	query := "SELECT data,secret <> '' FROM records WHERE kind='kms-provider'"
	var args []any
	if namespace != "" {
		query += " AND scope=?"
		args = append(args, namespaceScope(namespace))
	}
	rows, err := s.reader.QueryContext(ctx, query+" ORDER BY scope,key", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.KMSProvider, 0)
	for rows.Next() {
		var data []byte
		var configured bool
		if err = rows.Scan(&data, &configured); err != nil {
			return nil, err
		}
		var provider domain.KMSProvider
		if err = json.Unmarshal(data, &provider); err != nil {
			return nil, err
		}
		provider.CredentialConfigured = configured
		out = append(out, provider)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	for i := range out {
		out[i].UsedBy, err = s.KMSProviderUsedBy(ctx, out[i].Namespace, out[i].Name)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// KMSProviderUsedBy includes live references and retained encryption owners.
func (s *Store) KMSProviderUsedBy(ctx context.Context, namespace, name string) ([]string, error) {
	namespace = domain.NormalizedNamespace(namespace)
	clusters, err := s.ListClusters(ctx, namespace)
	if err != nil {
		return nil, err
	}
	out := []string{}
	live := make(map[string]bool)
	for _, c := range clusters {
		if e := c.Spec.Encryption; e != nil && e.KMS == name {
			out = append(out, c.Name)
			live[e.UID] = true
		}
	}
	rows, err := s.reader.QueryContext(ctx, "SELECT DISTINCT owner FROM encryption_keyring WHERE namespace=? AND kms=? ORDER BY owner", namespace, name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var owner string
		if err := rows.Scan(&owner); err != nil {
			return nil, err
		}
		if !live[owner] {
			out = append(out, "retained-keyring:"+owner)
		}
	}
	slices.Sort(out)
	return out, rows.Err()
}

// ListEncryptionKVPaths lists every owned or imported key path, including tombstones.
func (s *Store) ListEncryptionKVPaths(ctx context.Context, owner, mount string) ([]string, error) {
	rows, err := s.reader.QueryContext(ctx, "SELECT DISTINCT path FROM encryption_kv WHERE owner=? AND mount=? ORDER BY path", owner, mount)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	paths := []string{}
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return nil, err
		}
		paths = append(paths, path)
	}
	return paths, rows.Err()
}

// HasEncryptionRecords proves that the target owns the backup key and every
// engine-key record present by its completion, without requiring later rotations.
func (s *Store) HasEncryptionRecords(ctx context.Context, target, source, entry string, through time.Time) (bool, error) {
	var missing int
	err := s.reader.QueryRowContext(ctx, `SELECT
		NOT EXISTS (SELECT 1 FROM encryption_keyring src JOIN encryption_keyring dst
		ON dst.owner=? AND dst.id=src.id AND dst.cluster_uid=src.cluster_uid
		AND dst.kms=src.kms AND dst.kcv=src.kcv WHERE src.owner=? AND src.id=?)
		OR EXISTS (SELECT 1 FROM encryption_kv src WHERE src.owner=? AND src.created<=?
		AND (NOT EXISTS (SELECT 1 FROM encryption_kv dst WHERE dst.owner=?
		AND dst.mount=src.mount AND dst.path=src.path AND dst.version=src.version
		AND dst.entry=src.entry AND dst.sealed=src.sealed)
		OR NOT EXISTS (SELECT 1 FROM encryption_keyring sk JOIN encryption_keyring dk
		ON dk.owner=? AND dk.id=sk.id AND dk.cluster_uid=sk.cluster_uid
		AND dk.kms=sk.kms AND dk.kcv=sk.kcv WHERE sk.owner=? AND sk.id=src.entry)))`,
		target, source, entry, source, through.UnixNano(), target, target, source).Scan(&missing)
	return missing == 0, err
}

func refuseKMSReferences(ctx context.Context, tx *sql.Tx, namespace, name string) error {
	var n int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM encryption_keyring WHERE namespace=? AND kms=?", domain.NormalizedNamespace(namespace), name).Scan(&n); err != nil {
		return err
	}
	if n != 0 {
		return ErrKMSProviderReferenced
	}
	return nil
}

// DeleteKMSProvider refuses deletion even when only a deleted cluster's keyring remains.
func (s *Store) DeleteKMSProvider(ctx context.Context, namespace, name string) error {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = refuseKMSReferences(ctx, tx, namespace, name); err != nil {
		return err
	}
	r, err := tx.ExecContext(ctx, "DELETE FROM records WHERE kind='kms-provider' AND scope=? AND key=?", namespaceScope(namespace), name)
	if err = affected(r, err); err != nil {
		return err
	}
	return tx.Commit()
}

// RecordKMSVerification updates only verification metadata under the writer lock.
func (s *Store) RecordKMSVerification(ctx context.Context, namespace, name string, key *domain.KMSKeyIdentity, at time.Time, verifyError string) error {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var data []byte
	var sealed string
	if err = tx.QueryRowContext(ctx, "SELECT data,secret FROM records WHERE kind='kms-provider' AND scope=? AND key=?", namespaceScope(namespace), name).Scan(&data, &sealed); err != nil {
		return typed(err)
	}
	var v domain.KMSProvider
	if err = json.Unmarshal(data, &v); err != nil {
		return err
	}
	if err = checkEncryptionProvider(ctx, namespace, name, &v); err != nil {
		return err
	}
	v.Key = key
	v.VerifiedAt = &at
	v.VerifyError = verifyError
	v.UpdatedAt = time.Now().UTC()
	if err = put(ctx, tx, "kms-provider", namespaceScope(namespace), name, &v, sealed, "", "", false); err != nil {
		return err
	}
	return tx.Commit()
}

func putKeyring(ctx context.Context, tx *sql.Tx, namespace string, e *domain.KeyringEntry) error {
	if e.Owner == "" || e.ID == "" || e.ClusterUID == "" || e.KMS == "" || len(e.Wrapped) == 0 {
		return ErrInvalid
	}
	var n int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM records WHERE kind='kms-provider' AND scope=? AND key=?", namespaceScope(namespace), e.KMS).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	key, err := json.Marshal(e.Key)
	if err != nil {
		return err
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO encryption_keyring(owner,id,cluster_uid,namespace,kms,key_json,kcv,wrapped,imported,created,rewrapped) VALUES(?,?,?,?,?,?,?,?,?,?,?)", e.Owner, e.ID, e.ClusterUID, domain.NormalizedNamespace(namespace), e.KMS, key, e.KCV, e.Wrapped, e.Imported, e.CreatedAt.UnixNano(), nullableTime(e.RewrappedAt))
	return typed(err)
}
func nullableTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UnixNano()
}

// PutKeyringEntry inserts an entry without replacing existing wrapped material.
func (s *Store) PutKeyringEntry(ctx context.Context, namespace string, e *domain.KeyringEntry) error {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = putKeyring(ctx, tx, namespace, e); err != nil {
		return err
	}
	return tx.Commit()
}

// ListKeyring returns wrapped entries for internal use, ordered by original identity.
func (s *Store) ListKeyring(ctx context.Context, owner string) ([]domain.KeyringEntry, error) {
	rows, err := s.reader.QueryContext(ctx, "SELECT id,cluster_uid,kms,key_json,kcv,wrapped,imported,created,rewrapped FROM encryption_keyring WHERE owner=? ORDER BY id", owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.KeyringEntry, 0)
	for rows.Next() {
		e := domain.KeyringEntry{Owner: owner}
		var key []byte
		var created int64
		var at sql.NullInt64
		if err = rows.Scan(&e.ID, &e.ClusterUID, &e.KMS, &key, &e.KCV, &e.Wrapped, &e.Imported, &created, &at); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(key, &e.Key); err != nil {
			return nil, err
		}
		e.CreatedAt = time.Unix(0, created).UTC()
		if at.Valid {
			t := time.Unix(0, at.Int64).UTC()
			e.RewrappedAt = &t
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// RewrapKeyringEntryAndOperation commits a rewrapped key and its operation
// progress together. A failed checkpoint rolls back the keyring publication.
func (s *Store) RewrapKeyringEntryAndOperation(ctx context.Context, entry domain.KeyringEntry, wrapped []byte, key domain.KMSKeyIdentity, at time.Time, op *domain.Operation, c *domain.Cluster) error {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := rewrapKeyringEntry(ctx, tx, entry.Owner, entry.ID, entry.Wrapped, wrapped, key, at); err != nil {
		return err
	}
	if err := updateOperationAndClusterState(ctx, tx, op, c); err != nil {
		return err
	}
	return tx.Commit()
}

func rewrapKeyringEntry(ctx context.Context, db executor, owner, id string, previous, wrapped []byte, key domain.KMSKeyIdentity, at time.Time) error {
	if len(wrapped) == 0 {
		return ErrInvalid
	}
	b, err := json.Marshal(key)
	if err != nil {
		return err
	}
	r, err := db.ExecContext(ctx, "UPDATE encryption_keyring SET wrapped=?,key_json=?,rewrapped=? WHERE owner=? AND id=? AND wrapped=?", wrapped, b, at.UnixNano(), owner, id, previous)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return &EncryptionConflictError{}
	}
	return nil
}

// ListEncryptionKV includes tombstones; empty mount/path leave that filter open.
func (s *Store) ListEncryptionKV(ctx context.Context, owner, mount, path string) ([]agentapi.EncryptionKVRecord, error) {
	q := "SELECT mount,path,version,entry,sealed,created,deleted FROM encryption_kv WHERE owner=?"
	args := []any{owner}
	if mount != "" {
		q += " AND mount=?"
		args = append(args, mount)
	}
	if path != "" {
		q += " AND path=?"
		args = append(args, path)
	}
	rows, err := s.reader.QueryContext(ctx, q+" ORDER BY mount,path,version", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]agentapi.EncryptionKVRecord, 0)
	for rows.Next() {
		var r agentapi.EncryptionKVRecord
		var created int64
		var deleted sql.NullInt64
		if err = rows.Scan(&r.Mount, &r.Path, &r.Version, &r.Entry, &r.Sealed, &created, &deleted); err != nil {
			return nil, err
		}
		r.CreatedAt = time.Unix(0, created).UTC()
		if deleted.Valid {
			t := time.Unix(0, deleted.Int64).UTC()
			r.DeletedAt = &t
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// PutEncryptionKV atomically checks both next-version and optional Vault CAS.
func (s *Store) PutEncryptionKV(ctx context.Context, owner string, r agentapi.EncryptionKVRecord, cas *int) error {
	if owner == "" || r.Mount == "" || r.Path == "" || r.Entry == "" || len(r.Sealed) == 0 || r.DeletedAt != nil {
		return ErrInvalid
	}
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current int
	if err = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(version),0) FROM encryption_kv WHERE owner=? AND mount=? AND path=?", owner, r.Mount, r.Path).Scan(&current); err != nil {
		return err
	}
	if r.Version != current+1 || (cas != nil && *cas != current) {
		return &EncryptionConflictError{}
	}
	if r.CreatedAt.IsZero() {
		r.CreatedAt = time.Now().UTC()
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO encryption_kv(owner,mount,path,version,entry,sealed,created) VALUES(?,?,?,?,?,?,?)", owner, r.Mount, r.Path, r.Version, r.Entry, r.Sealed, r.CreatedAt.UnixNano())
	if err != nil {
		return typed(err)
	}
	return tx.Commit()
}

// DeleteEncryptionKV only tombstones versions; an empty list means latest.
func (s *Store) DeleteEncryptionKV(ctx context.Context, owner, mount, path string, versions []int) error {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().UTC().UnixNano()
	if len(versions) == 0 {
		_, err = tx.ExecContext(ctx, "UPDATE encryption_kv SET deleted=COALESCE(deleted,?) WHERE owner=? AND mount=? AND path=? AND version=(SELECT MAX(version) FROM encryption_kv WHERE owner=? AND mount=? AND path=?)", now, owner, mount, path, owner, mount, path)
	} else {
		for _, v := range versions {
			if v < 1 {
				return ErrInvalid
			}
			if _, err = tx.ExecContext(ctx, "UPDATE encryption_kv SET deleted=COALESCE(deleted,?) WHERE owner=? AND mount=? AND path=? AND version=?", now, owner, mount, path, v); err != nil {
				return err
			}
		}
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func importEncryption(ctx context.Context, tx *sql.Tx, target, source string) error {
	if target == "" || source == "" || target == source {
		return ErrInvalid
	}
	var n int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM encryption_keyring WHERE owner=?", source).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO encryption_keyring(owner,id,cluster_uid,namespace,kms,key_json,kcv,wrapped,imported,created,rewrapped) SELECT ?,id,cluster_uid,namespace,kms,key_json,kcv,wrapped,1,created,rewrapped FROM encryption_keyring WHERE owner=?", target, source); err != nil {
		return typed(err)
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO encryption_kv(owner,mount,path,version,entry,sealed,created,deleted) SELECT ?,mount,path,version,entry,sealed,created,deleted FROM encryption_kv WHERE owner=?", target, source)
	return typed(err)
}

// ImportEncryption preserves IDs, wrap AAD, record ciphertext, timestamps and tombstones.
func (s *Store) ImportEncryption(ctx context.Context, targetOwner, sourceOwner string) error {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = importEncryption(ctx, tx, targetOwner, sourceOwner); err != nil {
		return err
	}
	return tx.Commit()
}

type encryptionProviderKey struct{}
type encryptionProviderSnapshot struct {
	namespace string
	name      string
	kind      string
	config    []byte
}

// WithEncryptionProvider fences create-time escrow against provider configuration
// changes before the new keyring establishes its durable reference.
// The snapshot deliberately contains no credential.
func WithEncryptionProvider(ctx context.Context, provider *domain.KMSProvider) context.Context {
	return context.WithValue(ctx, encryptionProviderKey{}, encryptionProviderSnapshot{
		namespace: domain.NormalizedNamespace(provider.Namespace),
		name:      provider.Name,
		kind:      provider.Type,
		config:    bytes.Clone(provider.Config),
	})
}

func checkEncryptionProvider(ctx context.Context, namespace, name string, current *domain.KMSProvider) error {
	snapshot, ok := ctx.Value(encryptionProviderKey{}).(encryptionProviderSnapshot)
	if !ok {
		return nil
	}
	if snapshot.namespace != domain.NormalizedNamespace(namespace) || snapshot.name != name {
		return ErrInvalid
	}
	if current.Type != snapshot.kind || !bytes.Equal(current.Config, snapshot.config) {
		return &EncryptionConflictError{}
	}
	return nil
}

type encryptionCreateKey struct{}
type encryptionCreate struct {
	entries []domain.KeyringEntry
	source  string
}

// WithEncryptionCreate stages keyrings/imports in the cluster-create transaction.
func WithEncryptionCreate(ctx context.Context, entries []domain.KeyringEntry, sourceOwner string) context.Context {
	return context.WithValue(ctx, encryptionCreateKey{}, encryptionCreate{entries: entries, source: sourceOwner})
}
func stageEncryptionCreate(ctx context.Context, tx *sql.Tx, c *domain.Cluster) error {
	stage, ok := ctx.Value(encryptionCreateKey{}).(encryptionCreate)
	if !ok {
		return nil
	}
	if c.Spec.Encryption == nil || c.Spec.Encryption.UID == "" || len(stage.entries) == 0 {
		return ErrInvalid
	}
	if snapshot, ok := ctx.Value(encryptionProviderKey{}).(encryptionProviderSnapshot); ok {
		if snapshot.namespace != domain.NormalizedNamespace(c.Namespace) || snapshot.name != c.Spec.Encryption.KMS {
			return ErrInvalid
		}
		var data []byte
		if err := tx.QueryRowContext(ctx, "SELECT data FROM records WHERE kind='kms-provider' AND scope=? AND key=?", namespaceScope(snapshot.namespace), snapshot.name).Scan(&data); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return &EncryptionConflictError{}
			}
			return err
		}
		var current domain.KMSProvider
		if err := json.Unmarshal(data, &current); err != nil {
			return err
		}
		if err := checkEncryptionProvider(ctx, c.Namespace, c.Spec.Encryption.KMS, &current); err != nil {
			return err
		}
	}
	for i := range stage.entries {
		e := stage.entries[i]
		if e.Owner != c.Spec.Encryption.UID || e.KMS != c.Spec.Encryption.KMS {
			return ErrInvalid
		}
		if err := putKeyring(ctx, tx, c.Namespace, &e); err != nil {
			return err
		}
	}
	if stage.source != "" {
		return importEncryption(ctx, tx, c.Spec.Encryption.UID, stage.source)
	}
	return nil
}

// FindEncryptionOwner locates the original owner of a retained backup's entry.
func (s *Store) FindEncryptionOwner(ctx context.Context, namespace, entryID string) (string, error) {
	var owner string
	err := s.reader.QueryRowContext(ctx, "SELECT owner FROM encryption_keyring WHERE namespace=? AND id=? AND owner=cluster_uid ORDER BY owner LIMIT 1", domain.NormalizedNamespace(namespace), entryID).Scan(&owner)
	return owner, typed(err)
}

// EncryptionKeyring implements the status observation seam without exposing credentials.
func (s *Store) EncryptionKeyring(ctx context.Context, c *domain.Cluster) ([]domain.KeyringEntry, error) {
	if c.Spec.Encryption == nil {
		return nil, nil
	}
	return s.ListKeyring(ctx, c.Spec.Encryption.UID)
}

// MemberEncryption returns only public configuration; no wraps or credentials leave here.
func (s *Store) MemberEncryption(ctx context.Context, c *domain.Cluster) (*agentapi.EncryptionConfig, error) {
	spec := c.Spec.Encryption
	if spec == nil {
		return nil, nil
	}
	var provider domain.KMSProvider
	if _, _, err := s.get(ctx, "kms-provider", namespaceScope(c.Namespace), spec.KMS, &provider); err != nil {
		return nil, err
	}
	entries, err := s.ListKeyring(ctx, spec.UID)
	if err != nil {
		return nil, err
	}
	out := &agentapi.EncryptionConfig{Mode: spec.Mode, ClusterUID: spec.UID, KMS: agentapi.EncryptionKMS{Type: provider.Type, Public: provider.Config}}
	for _, e := range entries {
		out.Keyring = append(out.Keyring, agentapi.EncryptionKeyringEntry{ID: e.ID, ClusterUID: e.ClusterUID, KCV: e.KCV})
		if !e.Imported && e.ClusterUID == spec.UID {
			if out.Active != "" {
				return nil, fmt.Errorf("multiple active encryption entries: %w", ErrConflict)
			}
			out.Active = e.ID
		}
	}
	if out.Active == "" {
		return nil, ErrNotFound
	}
	return out, nil
}
