// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/domain"
)

func TestPhysicalRestoreEncryptionModes(t *testing.T) {
	for _, test := range []struct {
		name      string
		encrypted bool
		entry     string
		refuse    bool
	}{
		{"plain", false, "", false},
		{"encrypted imported source", true, "source-1", false},
		{"plain into encrypted", true, "", true},
		{"encrypted into plain", false, "source-1", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := validateRestoreEncryption(test.encrypted, test.entry)
			if (err != nil) != test.refuse {
				t.Fatalf("refusal=%v", err)
			}
			if err != nil && !strings.Contains(err.Error(), "mysqldump") {
				t.Fatal("missing logical migration guidance")
			}
		})
	}
}

func TestBackupEncryptionEntrySealedWithManifest(t *testing.T) {
	_, rc, _ := backupFixture(t, "single")
	base := inventoryBackup(t, rc, "encrypted-physical", "full", "", 10, time.Unix(10, 0))
	base.RecoveryIdentity = "new-encrypted-snapshot"
	base.EncryptionEntry = "source-1"
	if err := captureBackupAccess(t.Context(), rc, &base); err != nil {
		t.Fatal(err)
	}
	if err := sealBackupManifest(t.Context(), rc, &base, fixtureManifestDigest, 42); err != nil {
		t.Fatal(err)
	}
	refs, err := backupManifestRefs(t.Context(), rc, []domain.Backup{base}, base.MySQL.ObjectPaths)
	if err != nil || len(refs) != 1 || refs[0].EncryptionEntry != "source-1" {
		t.Fatal("recorded backup entry lost from sealed provenance", err)
	}
	base.EncryptionEntry = "substituted-entry"
	if _, err := backupManifestRefs(t.Context(), rc, []domain.Backup{base}, base.MySQL.ObjectPaths); err == nil {
		t.Fatal("inventory entry substituted for sealed backup entry")
	}
	if err := sealBackupManifest(t.Context(), rc, &base, fixtureManifestDigest, 42); err == nil {
		t.Fatal("sealed encryption entry was replaced")
	}
}
