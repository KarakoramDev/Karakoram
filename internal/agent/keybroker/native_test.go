// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package keybroker

import (
	"context"
	"encoding/base64"
	"fmt"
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
)

func nativeEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Skip(name + " is not set")
	}
	return value
}
func nativeTemp(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "broker-native-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}
func nativeWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}
func nativePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}
func nativeRun(t *testing.T, bin string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, bin, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s failed: %v\n%s", filepath.Base(bin), err, out)
	}
	return strings.TrimSpace(string(out))
}
func nativeProcess(t *testing.T, bin, logPath string, args ...string) func() {
	t.Helper()
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, args...)
	cmd.Stdout = log
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		_ = log.Close()
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); _ = log.Close(); close(done) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-done:
			case <-time.After(30 * time.Second):
				_ = cmd.Process.Kill()
				<-done
			}
		})
	}
	t.Cleanup(stop)
	return stop
}
func nativeWait(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("native database did not become ready")
}
func nativeBrokerFiles(t *testing.T, dir string) (*Broker, string, string, string) {
	t.Helper()
	b, address, ca, _ := startTLSBroker(t)
	caPath := filepath.Join(dir, "ca.pem")
	accessPath := filepath.Join(dir, "access")
	nativeWrite(t, caPath, string(ca))
	nativeWrite(t, accessPath, "test-access")
	return b, address, caPath, accessPath
}

func TestNativePGTDE(t *testing.T) {
	bin := nativeEnv(t, "KARAKORAM_TEST_PGTDE_BIN")
	dir := nativeTemp(t)
	_, address, ca, access := nativeBrokerFiles(t, dir)
	data := filepath.Join(dir, "data")
	port := strconv.Itoa(nativePort(t))
	nativeRun(t, filepath.Join(bin, "initdb"), "-D", data, "-U", "postgres", "--auth=trust")
	conf := fmt.Sprintf("\nport=%s\nunix_socket_directories='%s'\nlisten_addresses=''\nshared_preload_libraries='pg_tde'\npg_tde.cipher='aes_256'\n", port, dir)
	file, err := os.OpenFile(filepath.Join(data, "postgresql.conf"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString(conf); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	ctl := func(action string) {
		t.Helper()
		nativeRun(t, filepath.Join(bin, "pg_ctl"), "-D", data, "-l", filepath.Join(dir, "pg.log"), "-w", "-t", "30", action)
	}
	ctl("start")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, filepath.Join(bin, "pg_ctl"), "-D", data, "-w", "stop", "-m", "fast").Run()
	})
	query := func(sql string) string {
		t.Helper()
		return nativeRun(t, filepath.Join(bin, "psql"), "-X", "-h", dir, "-p", port, "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-At", "-c", sql)
	}
	query("CREATE EXTENSION pg_tde")
	query(fmt.Sprintf("SELECT pg_tde_add_global_key_provider_vault_v2('broker','%s','keys','%s','%s')", address, access, ca))
	query("SELECT pg_tde_create_key_using_global_key_provider('server-1','broker')")
	query("SELECT pg_tde_set_server_key_using_global_key_provider('server-1','broker')")
	query("SELECT pg_tde_create_key_using_global_key_provider('default-1','broker')")
	query("SELECT pg_tde_set_default_key_using_global_key_provider('default-1','broker')")
	query("ALTER SYSTEM SET pg_tde.wal_encrypt=on")
	query("ALTER SYSTEM SET default_table_access_method=tde_heap")
	ctl("restart")
	query("CREATE TABLE broker_test(id int PRIMARY KEY, value text) USING tde_heap; INSERT INTO broker_test VALUES (1,'native-pg-row')")
	if got := query("SELECT pg_tde_is_encrypted('broker_test'::regclass)"); got != "t" {
		t.Fatal(got)
	}
	ctl("restart")
	if got := query("SELECT value FROM broker_test WHERE id=1"); got != "native-pg-row" {
		t.Fatal(got)
	}
	if got := query("SHOW pg_tde.wal_encrypt"); got != "on" {
		t.Fatal(got)
	}
}

// privateMySQLTree isolates manifests and component configuration from the supplied
// runtime, including runtimes that share hardlinks with an artifact cache.
func privateMySQLTree(t *testing.T, source, dest string) {
	t.Helper()
	for _, dir := range []string{"bin", "lib", "lib/plugin"} {
		if err := os.MkdirAll(filepath.Join(dest, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	nativeRun(t, "cp", "--reflink=auto", filepath.Join(source, "bin/mysqld"), filepath.Join(dest, "bin/mysqld"))
	for _, dir := range []string{"lib", "lib/plugin"} {
		entries, err := os.ReadDir(filepath.Join(source, dir))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if dir == "lib" && entry.Name() == "plugin" || entry.Name() == "component_keyring_vault.cnf" {
				continue
			}
			if err := os.Symlink(filepath.Join(source, dir, entry.Name()), filepath.Join(dest, dir, entry.Name())); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.Symlink(filepath.Join(source, "share"), filepath.Join(dest, "share")); err != nil {
		t.Fatal(err)
	}
}
func TestNativeMySQL(t *testing.T) {
	source := nativeEnv(t, "KARAKORAM_TEST_MYSQLD_DIR")
	dir := nativeTemp(t)
	t.Cleanup(func() {
		if t.Failed() {
			for _, name := range []string{"mysql.log", "console.log"} {
				if log, err := os.ReadFile(filepath.Join(dir, name)); err == nil {
					lines := strings.Split(strings.TrimSpace(string(log)), "\n")
					if len(lines) > 20 {
						lines = lines[len(lines)-20:]
					}
					t.Logf("%s: %s", name, strings.ReplaceAll(strings.Join(lines, "\n"), "test-access", "[redacted]"))
				}
			}
		}
	})
	b, address, ca, _ := nativeBrokerFiles(t, dir)
	runtime := filepath.Join(dir, "runtime")
	privateMySQLTree(t, source, runtime)
	nativeWrite(t, filepath.Join(runtime, "bin/mysqld.my"), `{"components":"file://component_keyring_vault"}`)
	nativeWrite(t, filepath.Join(runtime, "lib/plugin/component_keyring_vault.cnf"), fmt.Sprintf(`{"vault_url":%q,"vault_ca":%q,"secret_mount_point":"keys","secret_mount_point_version":"AUTO","token":"test-access"}`, address, ca))
	socket := filepath.Join(dir, "mysql.sock")
	config := filepath.Join(dir, "my.cnf")
	nativeWrite(t, config, fmt.Sprintf("[mysqld]\nbasedir=%s\ndatadir=%s\nsocket=%s\npid-file=%s\nskip-networking\nmysqlx=OFF\nlog-error=%s\nserver-id=1\nlog-bin=binlog\ndefault_table_encryption=ON\ninnodb_redo_log_encrypt=ON\ninnodb_undo_log_encrypt=ON\nbinlog_encryption=ON\ninnodb_sys_tablespace_encrypt=ON\ninnodb_buffer_pool_size=32M\n", runtime, filepath.Join(dir, "data"), socket, filepath.Join(dir, "mysql.pid"), filepath.Join(dir, "mysql.log")))
	bin := filepath.Join(runtime, "bin/mysqld")
	nativeRun(t, bin, "--defaults-file="+config, "--initialize-insecure")
	query := func(sql string) string {
		t.Helper()
		return nativeRun(t, filepath.Join(source, "bin/mysql"), "--no-defaults", "-S", socket, "-uroot", "-N", "-e", sql)
	}
	start := func() func() {
		t.Helper()
		stop := nativeProcess(t, bin, filepath.Join(dir, "console.log"), "--defaults-file="+config)
		nativeWait(t, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			return exec.CommandContext(ctx, filepath.Join(source, "bin/mysqladmin"), "--no-defaults", "-S", socket, "-uroot", "ping").Run() == nil
		})
		return stop
	}
	stop := start()
	query("CREATE DATABASE broker_test; CREATE TABLE broker_test.t(id int PRIMARY KEY, value varchar(64)) ENCRYPTION='Y'; INSERT INTO broker_test.t VALUES(1,'native-mysql-row')")
	oldBinlog := strings.Fields(query("SHOW BINARY LOG STATUS"))[0]
	// A cold physical copy preserves the pre-rotation binlog encryption header.
	// Rotating the live directory may rewrite that header, so restarting only
	// the live directory would not prove retained-key restore compatibility.
	query("SET GLOBAL innodb_fast_shutdown=0")
	stop()
	snapshot := filepath.Join(dir, "before-rotation")
	nativeRun(t, "cp", "-a", "--reflink=auto", filepath.Join(dir, "data"), snapshot)
	file, err := os.Open(filepath.Join(snapshot, oldBinlog))
	if err != nil {
		t.Fatal(err)
	}
	var header [512]byte
	_, err = io.ReadFull(file, header[:])
	_ = file.Close()
	if err != nil || string(header[:4]) != "\xfdbin" || header[4] != 1 || header[5] != 1 || header[6] == 0 {
		t.Fatal("expected v1 encrypted pre-rotation binlog header")
	}
	id := string(header[7 : 7+int(header[6])])
	oldKeyPath := base64.StdEncoding.EncodeToString([]byte(strconv.Itoa(len(id)) + "_" + id + "0_"))
	stop = start()
	store := b.store.(*memoryStore)
	store.mu.Lock()
	beforeRotationDeletes := store.deletes
	store.mu.Unlock()
	query("ALTER INSTANCE ROTATE INNODB MASTER KEY; ALTER INSTANCE ROTATE BINLOG MASTER KEY; ALTER INSTANCE ROTATE BINLOG MASTER KEY")
	stop()
	store.mu.Lock()
	rotationDeleted := store.deletes > beforeRotationDeletes
	oldKey := findVersion(store.paths[oldKeyPath], 0)
	oldKeyDeleted := oldKey != nil && oldKey.DeletedAt != nil
	retained := 0
	for _, versions := range store.paths {
		for _, v := range versions {
			if v.DeletedAt != nil {
				retained++
			}
		}
	}
	store.mu.Unlock()
	if !rotationDeleted || retained == 0 || !oldKeyDeleted {
		t.Fatal("native double rotation did not tombstone old keys")
	}
	// Restore the COPY, not the post-rotation live datadir/binlogs, at the same
	// location so MySQL's persisted absolute paths still name copied files.
	if err := os.Rename(filepath.Join(dir, "data"), filepath.Join(dir, "after-rotation")); err != nil {
		t.Fatal(err)
	}
	nativeRun(t, "cp", "-a", "--reflink=auto", snapshot, filepath.Join(dir, "data"))
	stop = start()
	defer stop()
	if got := query("SELECT value FROM broker_test.t WHERE id=1"); got != "native-mysql-row" {
		t.Fatal(got)
	}
	if got := query("SELECT ENCRYPTION FROM information_schema.INNODB_TABLESPACES WHERE NAME='broker_test/t'"); got != "Y" {
		t.Fatal(got)
	}
	if events := query("SHOW BINLOG EVENTS IN '" + oldBinlog + "'"); !strings.Contains(events, "Write_rows") {
		t.Fatalf("restored pre-rotation encrypted binlog unreadable: %s", events)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.deletes <= beforeRotationDeletes {
		t.Fatal("native rotation did not exercise DELETE")
	}
}
