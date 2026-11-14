// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package backupstorage

import (
	"errors"
	"net/http"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/domain"
)

type noEncryptedInventoryRead struct{ t *testing.T }

func (transport noEncryptedInventoryRead) RoundTrip(*http.Request) (*http.Response, error) {
	transport.t.Error("control plane accessed an encrypted repository inventory")
	return nil, errors.New("inventory access forbidden")
}

func TestEncryptedPostgresSetDeletionNeverReadsInventory(t *testing.T) {
	backup := domain.Backup{
		Namespace: "default", Cluster: "orders", Storage: "archive", EncryptionEntry: "entry-1",
		Postgres: &domain.PostgresBackup{Label: "20261017-021859F", Repository: "archive/postgres/default/orders-incarnation"},
	}
	storage := domain.BackupStorage{Name: "archive", Type: "s3", EndpointURL: "https://objects.example", Bucket: "backups"}
	err := deletePostgresBackup(t.Context(), storage, backup, noEncryptedInventoryRead{t})
	if !errors.Is(err, ErrEncryptedPostgresSetDeletion) {
		t.Fatalf("encrypted set deletion was not refused: %v", err)
	}
}

func TestEncryptedPostgresWholeRepositoryDeletionUsesOnlyPrefix(t *testing.T) {
	const repository = "production/postgres/default/orders-incarnation"
	const other = "production/postgres/default/orders-other/backup/kk/backup.info"
	fixture := newVersionedS3(
		storedVersion{Key: repository + "/backup/kk/backup.info", VersionID: "encrypted-v1"},
		storedVersion{Key: repository + "/backup/kk/backup.info", VersionID: "encrypted-v2"},
		storedVersion{Key: repository + "/archive/kk/wal", VersionID: "wal-v1"},
		storedVersion{Key: other, VersionID: "preserve"},
	)
	storage, transport := storageFixture(t, fixture)
	if err := deletePostgresRepository(t.Context(), storage, "default", "orders", repository, transport); err != nil {
		t.Fatal(err)
	}
	if len(fixture.objects) != 1 {
		t.Fatal("whole encrypted repository deletion did not preserve only the unrelated prefix")
	}
	if _, exists := fixture.objects[versionKey(storedVersion{Key: other, VersionID: "preserve"})]; !exists {
		t.Fatal("deleted another repository")
	}
}
