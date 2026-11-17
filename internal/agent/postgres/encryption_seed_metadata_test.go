// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestEncryptedFetchLeavesMetadataDirectoryToNativeExtractor(t *testing.T) {
	for _, missing := range []bool{false, true} {
		name := "complete"
		if missing {
			name = "missing-native-metadata"
		}
		t.Run(name, func(t *testing.T) {
			p := dataPaths(t.TempDir())
			s := encryptedSpec()
			s.BinDir = filepath.Join(p.root, "bin")
			if err := os.MkdirAll(s.BinDir, 0700); err != nil {
				t.Fatal(err)
			}
			write := func(path, body string) {
				t.Helper()
				if err := os.WriteFile(path, []byte(body), 0700); err != nil {
					t.Fatal(err)
				}
			}
			write(filepath.Join(s.BinDir, "psql"), `#!/bin/sh
set -eu
while IFS= read -r line; do
 case "$line" in
  '\o '*) printf '%s\n' 1663_keys 1664_providers wal_keys keys_version >"${line#* }" ;;
  '\! touch '*) touch "${line#*touch }" ;;
 esac
done
`)
			write(filepath.Join(s.BinDir, "pg_tde_basebackup"), `#!/bin/sh
set -eu
# Match the native PostgreSQL 18 archive extractor's ownership of this mkdir.
mkdir pg_tde
for file in 1663_keys 1664_providers wal_keys keys_version; do
 if [ "$file" = wal_keys ] && [ "$KK_OMIT_METADATA" = true ]; then continue; fi
 printf 'native archive metadata\n' >"pg_tde/$file"
done
printf '%s\n' 'write-ahead log start point: 0/1000028' 'write-ahead log end point: 0/1000100' 'base backup completed'
`)
			wrapper := filepath.Join(p.root, "seed")
			write(wrapper, encryptionToolScript(s, p, "pg_tde_basebackup"))
			cmd := exec.CommandContext(t.Context(), wrapper, "--pgdata="+p.pgdata, "--dbname=host=synthetic user=replication", "-X", "stream")
			omit := "false"
			if missing {
				omit = "true"
			}
			cmd.Env = append(os.Environ(), "KK_OMIT_METADATA="+omit)
			out, err := cmd.CombinedOutput()
			if missing {
				if err == nil || !strings.Contains(string(out), "missing native key metadata") {
					t.Fatalf("missing metadata accepted: %v\n%s", err, out)
				}
			} else if err != nil {
				t.Fatalf("native extractor could not create metadata directory: %v\n%s", err, out)
			}
			_, receiptErr := os.Stat(filepath.Join(p.root, encryptionBootstrapReceipt))
			if missing && !os.IsNotExist(receiptErr) || !missing && receiptErr != nil {
				t.Fatalf("metadata proof disagrees with completion receipt: %v", receiptErr)
			}
		})
	}
}
