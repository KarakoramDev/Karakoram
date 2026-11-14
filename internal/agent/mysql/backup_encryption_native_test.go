// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	mysqldriver "github.com/go-sql-driver/mysql"
)

type backupNativeStore struct {
	mu     sync.Mutex
	values map[string][]keybroker.Version
}

func (s *backupNativeStore) Put(_ context.Context, mount, path string, version int, cas *int, data []byte) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := mount + "/" + path
	current := len(s.values[key])
	if version != current+1 || cas != nil && *cas != current {
		return time.Time{}, keybroker.ErrConflict
	}
	now := time.Now().UTC()
	s.values[key] = append(s.values[key], keybroker.Version{Version: version, Data: bytes.Clone(data), CreatedAt: now})
	return now, nil
}
func (s *backupNativeStore) Fetch(_ context.Context, mount, path string) ([]keybroker.Version, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := append([]keybroker.Version(nil), s.values[mount+"/"+path]...)
	for i := range out {
		out[i].Data = bytes.Clone(out[i].Data)
	}
	return out, nil
}
func (s *backupNativeStore) Delete(_ context.Context, mount, path string, versions []int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.values[mount+"/"+path] {
		v := &s.values[mount+"/"+path][i]
		for _, version := range versions {
			if v.Version == version {
				now := time.Now().UTC()
				v.DeletedAt = &now
			}
		}
	}
	return nil
}

func (s *backupNativeStore) List(_ context.Context, mount string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var paths []string
	for key := range s.values {
		if path, ok := strings.CutPrefix(key, mount+"/"); ok {
			paths = append(paths, path)
		}
	}
	return paths, nil
}

// TestNativeEncryptedPhysicalChain uses real encrypted InnoDB tablespaces, the
// production keyring renderer and an ephemeral TLS key broker. It never modifies
// the supplied native artifacts: only symlinks/new files in a private launcher.
func TestNativeEncryptedPhysicalChain(t *testing.T) {
	server := os.Getenv("KARAKORAM_MYSQL_BIN_DIR")
	xb := os.Getenv("KARAKORAM_MYSQL_XTRABACKUP_DIR")
	if server == "" || xb == "" {
		t.Skip("set KARAKORAM_MYSQL_BIN_DIR and KARAKORAM_MYSQL_XTRABACKUP_DIR for native encrypted physical recovery")
	}
	server = filepath.Dir(server)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	root, err := os.MkdirTemp("", "kk-backup-native-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	cert, ca, err := keybroker.NewEphemeralTLS()
	if err != nil {
		t.Fatal(err)
	}
	store := &backupNativeStore{values: map[string][]keybroker.Version{}}
	broker := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: "native-backup-test", Certificate: cert}, store, nil)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	brokerDone := make(chan error, 1)
	go func() { brokerDone <- broker.Serve(ln) }()
	t.Cleanup(func() { broker.Close(); <-brokerDone })
	caFile := filepath.Join(root, "broker-ca.pem")
	if err = os.WriteFile(caFile, ca, 0600); err != nil {
		t.Fatal(err)
	}
	s := myspec.Spec{Encrypted: true, Role: myspec.RoleData, ServerDir: filepath.Join(root, "launcher"), XtraBackupDir: xb}
	for _, dir := range []string{"bin", "lib/plugin"} {
		if err = os.MkdirAll(filepath.Join(s.ServerDir, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err = os.Symlink(filepath.Join(server, "bin/mysqld"), filepath.Join(s.ServerDir, "bin/mysqld")); err != nil {
		t.Fatal(err)
	}
	plugins, err := os.ReadDir(filepath.Join(server, "lib/plugin"))
	if err != nil {
		t.Fatal(err)
	}
	for _, plugin := range plugins {
		if strings.HasSuffix(plugin.Name(), ".so") {
			if err = os.Symlink(filepath.Join(server, "lib/plugin", plugin.Name()), filepath.Join(s.ServerDir, "lib/plugin", plugin.Name())); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err = writeKeyringConfig(s, "https://"+ln.Addr().String(), caFile, "native-backup-test"); err != nil {
		t.Fatal(err)
	}
	makeConfig := func(name string) (string, string, string) {
		t.Helper()
		data := filepath.Join(root, name)
		socket := filepath.Join(root, name+".sock")
		config := filepath.Join(root, name+".cnf")
		text := "[mysqld]\nbasedir=" + server + "\nplugin-dir=" + filepath.Join(s.ServerDir, "lib/plugin") + "\ndatadir=" + data + "\nsocket=" + socket + "\npid-file=" + filepath.Join(root, name+".pid") + "\nlog-error=" + filepath.Join(root, name+".log") + "\nskip-networking\nserver-id=1\ngtid-mode=ON\nenforce-gtid-consistency=ON\nlog-bin=" + filepath.Join(data, "binlog") + "\ninnodb-buffer-pool-size=64M\ninnodb-redo-log-capacity=64M\n"
		for _, option := range encryptedServerOptions {
			text += option + "=ON\n"
		}
		if err := os.WriteFile(config, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		return config, data, socket
	}
	start := func(config, socket string) (*sql.DB, func()) {
		t.Helper()
		cmd := exec.CommandContext(ctx, filepath.Join(s.ServerDir, "bin/mysqld"), "--defaults-file="+config)
		cmd.Env = nativeEnv()
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait(); close(done) }()
		cfg := mysqldriver.NewConfig()
		cfg.Net = "unix"
		cfg.Addr = socket
		cfg.User = "root"
		cfg.Timeout = time.Second
		db, err := sql.Open("mysql", cfg.FormatDSN())
		if err != nil {
			t.Fatal(err)
		}
		var once sync.Once
		stop := func() {
			once.Do(func() {
				_, _ = db.ExecContext(ctx, "SET GLOBAL innodb_fast_shutdown=0")
				db.Close()
				_ = cmd.Process.Signal(syscall.SIGTERM)
				select {
				case <-done:
				case <-time.After(15 * time.Second):
					_ = cmd.Process.Kill()
					<-done
				}
			})
		}
		t.Cleanup(stop)
		for {
			if db.PingContext(ctx) == nil {
				return db, stop
			}
			select {
			case err := <-done:
				raw, _ := os.ReadFile(strings.TrimSuffix(config, ".cnf") + ".log")
				// Retain only native error identifiers, never native text or keys.
				var codes []string
				for _, line := range strings.Split(string(raw), "\n") {
					if !strings.Contains(line, "[ERROR]") {
						continue
					}
					for _, field := range strings.Fields(line) {
						if strings.HasPrefix(field, "[MY-") {
							codes = append(codes, field)
						}
					}
				}
				t.Logf("native startup error codes: %v", codes)
				for _, hint := range []string{"innodb_sys_tablespace_encrypt", "keyring", "Permission denied", "Address already in use", "No such file"} {
					if strings.Contains(string(raw), hint) {
						t.Logf("native startup diagnostic category: %s", hint)
					}
				}
				t.Fatalf("native encrypted server exited: %v", err)
			case <-ctx.Done():
				t.Fatal("native encrypted server readiness timeout")
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	config, data, socket := makeConfig("source")
	init := exec.CommandContext(ctx, filepath.Join(s.ServerDir, "bin/mysqld"), "--defaults-file="+config, "--initialize-insecure")
	init.Env = nativeEnv()
	if err = init.Run(); err != nil {
		t.Fatalf("native encrypted initialization: %v", err)
	}
	db, stopSource := start(config, socket)
	execSQL := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	execSQL("ALTER TABLESPACE mysql ENCRYPTION='Y'")
	execSQL("CREATE DATABASE encrypted_recovery")
	execSQL("CREATE TABLE encrypted_recovery.rows_test(id INT PRIMARY KEY, value_text VARCHAR(100))")
	execSQL("INSERT INTO encrypted_recovery.rows_test VALUES(1,'BACKUP_PRIVATE_NATIVE_MARKER')")
	runtime := &backupKeyRuntime{ready: true, entry: "source-1"}
	backup := func(name string, lsn uint64) (string, myspec.BackupResult) {
		t.Helper()
		lsndir := filepath.Join(root, name+"-lsn")
		if err := os.Mkdir(lsndir, 0700); err != nil {
			t.Fatal(err)
		}
		args := []string{"--no-defaults", "--backup", "--stream=xbstream", "--parallel=1", "--read-buffer-size=1M", "--lock-ddl", "--extra-lsndir=" + lsndir, "--target-dir=" + filepath.Join(lsndir, "target"), "--datadir=" + data, "--socket=" + socket, "--user=root", "--encrypt=AES256"}
		if lsn != 0 {
			args = append(args, "--incremental-lsn="+strconv.FormatUint(lsn, 10))
		}
		args = append(args, keyringBackupArgs(s)...)
		cmd := backupCommand(ctx, s, "xtrabackup", args...)
		closeKey, err := attachBackupKey(cmd, runtime, "source-1")
		if err != nil {
			t.Fatal(err)
		}
		defer closeKey()
		reader, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err = cmd.Start(); err != nil {
			t.Fatal(err)
		}
		streamFile, err := os.Create(filepath.Join(root, name+".xbs"))
		if err != nil {
			t.Fatal(err)
		}
		manifest, streamErr := captureBackupStream(reader, streamFile, io.Discard, "repo/base/"+name)
		closeErr := streamFile.Close()
		runErr := cmd.Wait()
		if streamErr != nil || runErr != nil || closeErr != nil {
			t.Fatalf("native encrypted backup stream=%v command=%v close=%v", streamErr, runErr, closeErr)
		}
		streamBytes, err := os.ReadFile(streamFile.Name())
		if err != nil || bytes.Contains(streamBytes, []byte("BACKUP_PRIVATE_NATIVE_MARKER")) {
			t.Fatal("plaintext row marker in native encrypted backup", err)
		}
		foundEncrypted, foundMeta := false, false
		for _, object := range manifest.Objects {
			foundEncrypted = foundEncrypted || strings.Contains(object.Key, ".xbcrypt.")
			foundMeta = foundMeta || strings.Contains(object.Key, ".meta.")
		}
		if !foundEncrypted || lsn != 0 && !foundMeta {
			t.Fatal("encrypted stream/incremental metadata missing")
		}
		out := filepath.Join(root, name+"-extract")
		if err = os.Mkdir(out, 0700); err != nil {
			t.Fatal(err)
		}
		input, err := os.Open(streamFile.Name())
		if err != nil {
			t.Fatal(err)
		}
		defer input.Close()
		extract := backupCommand(ctx, s, "xbstream", "-x", "--decrypt=AES256", "-C", out)
		extract.Stdin = input
		closeExtractKey, err := attachBackupKey(extract, runtime, "source-1")
		if err != nil {
			t.Fatal(err)
		}
		defer closeExtractKey()
		if err = extract.Run(); err != nil {
			t.Fatal(err)
		}
		metadata, err := ParseBackupMetadata(out)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = backupSourceUUID(out); err != nil {
			t.Fatal(err)
		}
		return out, metadata
	}
	full, fullMetadata := backup("full", 0)
	execSQL("INSERT INTO encrypted_recovery.rows_test VALUES(2,'BACKUP_PRIVATE_NATIVE_MARKER_incremental')")
	incremental, incrementalMetadata := backup("incremental", fullMetadata.ToLSN)
	if incrementalMetadata.FromLSN != fullMetadata.ToLSN {
		t.Fatal("incremental LSN continuity mismatch")
	}
	stopSource()
	for _, args := range prepareArguments(full, []string{incremental}) {
		args = append(args, keyringBackupArgs(s)...)
		if err = backupCommand(ctx, s, "xtrabackup", args...).Run(); err != nil {
			t.Fatalf("native encrypted prepare: %v", err)
		}
	}
	restoreConfig, restoreData, restoreSocket := makeConfig("restored")
	if err = privateDir(restoreData); err != nil {
		t.Fatal(err)
	}
	args := append([]string{"--no-defaults", "--move-back", "--target-dir=" + full, "--datadir=" + restoreData}, keyringBackupArgs(s)...)
	if err = backupCommand(ctx, s, "xtrabackup", args...).Run(); err != nil {
		t.Fatalf("native encrypted move-back: %v", err)
	}
	if err = os.Remove(filepath.Join(restoreData, "auto.cnf")); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	restored, stopRestored := start(restoreConfig, restoreSocket)
	var rows int
	if err = restored.QueryRowContext(ctx, "SELECT COUNT(*) FROM encrypted_recovery.rows_test WHERE value_text LIKE 'BACKUP_PRIVATE_NATIVE_MARKER%'").Scan(&rows); err != nil || rows != 2 {
		t.Fatalf("restored full+incremental rows=%d err=%v", rows, err)
	}
	var encrypted string
	if err = restored.QueryRowContext(ctx, "SELECT ENCRYPTION FROM information_schema.innodb_tablespaces WHERE NAME='encrypted_recovery/rows_test'").Scan(&encrypted); err != nil || encrypted != "Y" {
		t.Fatal("restored tablespace not encrypted", err)
	}
	stopRestored()
	t.Log("encrypted full+incremental /dev/fd/3 backup, xbstream decryption, keyring prepare/move-back, two restored encrypted rows verified")
}
