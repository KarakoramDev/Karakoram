// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"bytes"
	"encoding/base64"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

type backupKeyRuntime struct {
	ready     bool
	entry     string
	requested string
	purpose   string
	derived   []byte
	err       error
}

func (r *backupKeyRuntime) Ready() bool         { return r.ready }
func (*backupKeyRuntime) BrokerURL() string     { return "" }
func (*backupKeyRuntime) CAFile() string        { return "" }
func (*backupKeyRuntime) TokenFile() string     { return "" }
func (*backupKeyRuntime) Token() string         { return "" }
func (r *backupKeyRuntime) ActiveEntry() string { return r.entry }
func (r *backupKeyRuntime) BackupKey(entry, purpose string) ([]byte, error) {
	r.requested, r.purpose = entry, purpose
	r.derived = bytes.Repeat([]byte{0x71}, 32)
	return r.derived, r.err
}
func (*backupKeyRuntime) EngineKey(string, string, int) (map[string]any, bool) { return nil, false }

func TestBackupKeyUsesPrivateDescriptor(t *testing.T) {
	runtime := &backupKeyRuntime{ready: true, entry: "target-1"}
	cmd := exec.Command("/bin/sh", "-c", `test "$1" = --encrypt-key-file=/dev/fd/3 && test "$(wc -c < /dev/fd/3)" = 32`, "key-check")
	cmd.Env = nativeEnv()
	closeKey, err := attachBackupKey(cmd, runtime, "imported-source-1")
	if err != nil {
		t.Fatal(err)
	}
	defer closeKey()
	encoded := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x71}, 24))
	if strings.Contains(strings.Join(cmd.Args, " ")+strings.Join(cmd.Env, " ")+cmd.String(), encoded) {
		t.Fatal("key exposed in command or environment")
	}
	if !bytes.Equal(runtime.derived, make([]byte, 32)) {
		t.Fatal("derived key was not zeroed")
	}
	if runtime.requested != "imported-source-1" || runtime.purpose != encryption.PurposeXtraBackup {
		t.Fatal("wrong restore entry or derivation purpose")
	}
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("descriptor child: %v", err)
	}
	if bytes.Contains(output, []byte(encoded)) {
		t.Fatal("key exposed in output")
	}
}

func TestBackupKeyFailuresAndUnencryptedCommand(t *testing.T) {
	cmd := exec.Command("/bin/true")
	before := cmd.String()
	closeKey, err := attachBackupKey(cmd, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	closeKey()
	if cmd.String() != before || len(cmd.ExtraFiles) != 0 {
		t.Fatal("unencrypted command changed")
	}
	for _, runtime := range []*backupKeyRuntime{nil, {}, {ready: true, err: errors.New("sensitive native detail")}} {
		var err error
		if runtime == nil {
			_, err = attachBackupKey(exec.Command("/bin/true"), nil, "source-1")
		} else {
			_, err = attachBackupKey(exec.Command("/bin/true"), runtime, "source-1")
		}
		if err == nil || strings.Contains(err.Error(), "sensitive") {
			t.Fatal("key error not safely refused")
		}
	}
}

func TestEncryptedStreamManifestAndPlainIncrementalMetadata(t *testing.T) {
	names := []string{"xtrabackup_checkpoints", "xtrabackup_info.xbcrypt", "xtrabackup_binlog_info.xbcrypt", "backup-my.cnf.xbcrypt", "db/table.ibd.delta.xbcrypt", "db/table.ibd.meta", "undo_001.meta"}
	var stream, expected bytes.Buffer
	for _, name := range names {
		for _, kind := range []byte{'P', 'E'} {
			payload := []byte("ciphertext or public checkpoint")
			frame := nativeXBFrame(kind, name, payload, 0, nil)
			stream.Write(frame)
			if backupStreamMetadataFile(name) {
				expected.Write(frame)
			}
		}
	}
	var cloud, metadata bytes.Buffer
	manifest, err := captureBackupStream(&stream, &cloud, &metadata, "repo/base/incremental")
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Objects) != 2*len(names) || !bytes.Equal(metadata.Bytes(), expected.Bytes()) {
		t.Fatal("encrypted frame or plaintext incremental metadata lost")
	}
	for _, name := range names[1:4] {
		if !backupStreamMetadataFile(name) {
			t.Fatal("encrypted scalar metadata missing")
		}
	}
}

// This native gate exercises both accepted /dev/fd paths without Vault or a
// running server. Full encrypted-tablespace recovery additionally needs a broker.
func TestNativeEncryptedBackupDescriptorRoundTrip(t *testing.T) {
	dir := os.Getenv("KARAKORAM_MYSQL_XTRABACKUP_DIR")
	if dir == "" {
		t.Skip("set KARAKORAM_MYSQL_XTRABACKUP_DIR for native encrypted stream verification")
	}
	s := myspec.Spec{XtraBackupDir: dir}
	runtime := &backupKeyRuntime{ready: true}
	plain := []byte("encrypted-stream-private-row-marker")
	encrypt := backupCommand(t.Context(), s, "xbcrypt", "--encrypt-algo=AES256")
	encrypt.Stdin = bytes.NewReader(plain)
	closeKey, err := attachBackupKey(encrypt, runtime, "source-1")
	if err != nil {
		t.Fatal(err)
	}
	cipher, err := encrypt.Output()
	closeKey()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(cipher, plain) {
		t.Fatal("plaintext in encrypted backup")
	}
	root := t.TempDir()
	for _, name := range []string{"backup-my.cnf", "db/table.ibd.delta"} {
		path := filepath.Join(root, name+".xbcrypt")
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, cipher, 0600); err != nil {
			t.Fatal(err)
		}
	}
	create := backupCommand(t.Context(), s, "xbstream", "-c", "backup-my.cnf.xbcrypt", "db/table.ibd.delta.xbcrypt")
	create.Dir = root
	stream, err := create.Output()
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	extract := backupCommand(t.Context(), s, "xbstream", "-x", "--decrypt=AES256", "-C", out)
	extract.Stdin = bytes.NewReader(stream)
	closeKey, err = attachBackupKey(extract, runtime, "source-1")
	if err != nil {
		t.Fatal(err)
	}
	output, err := extract.CombinedOutput()
	closeKey()
	if err != nil {
		t.Fatalf("native extract: %v (%s)", err, output)
	}
	for _, name := range []string{"backup-my.cnf", "db/table.ibd.delta"} {
		got, err := os.ReadFile(filepath.Join(out, name))
		if err != nil || !bytes.Equal(got, plain) {
			t.Fatalf("native decrypted entry: %v", err)
		}
	}
	// xtrabackup --decrypt invokes xbcrypt, so explicitly include its bin dir.
	single := t.TempDir()
	if err := os.WriteFile(filepath.Join(single, "row.xbcrypt"), cipher, 0600); err != nil {
		t.Fatal(err)
	}
	decrypt := backupCommand(t.Context(), s, "xtrabackup", "--no-defaults", "--decrypt=AES256", "--remove-original", "--target-dir="+single)
	decrypt.Env = append(decrypt.Env, "PATH="+filepath.Join(dir, "bin")+":/usr/bin:/bin")
	closeKey, err = attachBackupKey(decrypt, runtime, "source-1")
	if err != nil {
		t.Fatal(err)
	}
	output, err = decrypt.CombinedOutput()
	closeKey()
	if err != nil {
		t.Fatalf("native xtrabackup decrypt: %v (%s)", err, output)
	}
	got, err := os.ReadFile(filepath.Join(single, "row"))
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatal("xtrabackup descriptor decryption mismatch")
	}
}

func TestEncryptedManifestMetadataSelection(t *testing.T) {
	prefix := "repo/base/encrypted"
	objects := map[string][]byte{}
	var stream, expected bytes.Buffer
	for _, name := range []string{"xtrabackup_checkpoints", "backup-my.cnf.xbcrypt", "db/table.ibd.delta.xbcrypt", "db/table.ibd.meta"} {
		frame := nativeXBFrame('P', name, []byte("opaque source bytes"), 0, nil)
		stream.Write(frame)
		objects[prefix+"/"+name+".00000000000000000000"] = frame
		if name == "xtrabackup_checkpoints" || name == "backup-my.cnf.xbcrypt" {
			expected.Write(frame)
		}
	}
	var cloud, metadata bytes.Buffer
	manifest, err := captureBackupStream(&stream, &cloud, &metadata, prefix)
	if err != nil {
		t.Fatal(err)
	}
	raw, digest, err := manifest.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	objects[metadataObject(prefix, physicalManifestName)] = raw
	repo := manifestS3Fixture(t, objects)
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "xbstream"), []byte("#!/bin/sh\ncat > \"$3/assembled\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(root, "metadata")
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	runtime := &backupKeyRuntime{ready: true}
	ref := myspec.BackupManifestRef{ObjectPrefix: prefix, Digest: digest, Size: int64(len(raw)), EncryptionEntry: "imported-source-1"}
	if err := extractVerifiedBackup(t.Context(), myspec.Spec{XtraBackupDir: root}, repo, ref, out, []string{"xtrabackup_checkpoints", "backup-my.cnf"}, runtime); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(out, "assembled"))
	// Manifest order is lexical, not the original inter-file source order.
	if err != nil || len(got) != expected.Len() || bytes.Contains(got, []byte("table.ibd")) {
		t.Fatal("encrypted metadata selection failed", err)
	}
	if !bytes.Contains(got, []byte("backup-my.cnf.xbcrypt")) || !bytes.Contains(got, []byte("xtrabackup_checkpoints")) || runtime.requested != "imported-source-1" {
		t.Fatal("encrypted source metadata or recorded entry missing")
	}
}

func TestRestoreEncryptionModeAndFrozenEntry(t *testing.T) {
	prefix := "repo/base/full"
	ref := myspec.BackupManifestRef{ObjectPrefix: prefix, Digest: physicalManifestTestDigest, Size: 42}
	request := myspec.RestoreRequest{Receipt: "restore-encryption", Restore: myspec.Restore{Source: testBackupRepository(), ObjectPaths: []string{prefix}, ObjectManifests: []myspec.BackupManifestRef{ref}}}
	for _, encrypted := range []bool{false, true} {
		for _, entry := range []string{"", "source-1"} {
			request.Restore.ObjectManifests[0].EncryptionEntry = entry
			err := validateRestore(myspec.Spec{Encrypted: encrypted}, request.Restore)
			if (err == nil) != (encrypted == (entry != "")) {
				t.Fatalf("encryption mode refusal: encrypted=%v entryPresent=%v err=%v", encrypted, entry != "", err)
			}
		}
	}
	before := restoreHash(request)
	request.Restore.ObjectManifests[0].EncryptionEntry = "another-source-entry"
	if restoreHash(request) == before {
		t.Fatal("restore intent did not bind the recorded encryption entry")
	}
	receipt := restoreReceipt{Backup: myspec.BackupResult{EncryptionEntry: "source-1"}, Replay: &restoreReplayPlan{}}
	before, err := frozenRestorePlanDigest(receipt)
	if err != nil {
		t.Fatal(err)
	}
	receipt.Backup.EncryptionEntry = "another-source-entry"
	after, err := frozenRestorePlanDigest(receipt)
	if err != nil || before == after {
		t.Fatal("frozen plan did not bind the backup encryption entry")
	}
}

func TestBackupKeyPersistedEncoding(t *testing.T) {
	cmd := exec.Command("/bin/true")
	runtime := &backupKeyRuntime{ready: true}
	closeKey, err := attachBackupKey(cmd, runtime, "source-1")
	if err != nil {
		t.Fatal(err)
	}
	defer closeKey()
	var key [33]byte
	defer encryption.Zero(key[:])
	n, err := cmd.ExtraFiles[0].Read(key[:])
	if err != nil || n != 32 || !bytes.Equal(key[:n], []byte("cXFxcXFxcXFxcXFxcXFxcXFxcXFxcXFx")) {
		t.Fatal("persisted XtraBackup key encoding changed")
	}
}
