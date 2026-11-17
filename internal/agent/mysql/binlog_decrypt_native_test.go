// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package mysql

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

// TestNativeBinlogDecrypt uses only private temporary configuration, manifests
// and plugin symlinks. It never changes files in the supplied MySQL runtime.
func TestNativeBinlogDecrypt(t *testing.T) {
	server := os.Getenv("KARAKORAM_TEST_MYSQLD_DIR")
	if server == "" {
		t.Skip("set KARAKORAM_TEST_MYSQLD_DIR to run native binlog encryption")
	}
	vault := os.Getenv("KARAKORAM_TEST_VAULT_BIN")
	if vault == "" {
		vault = "vault"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	root := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	// A throwaway dev server holds all credentials and key records in memory.
	credential := "ephemeral-binlog-test"
	// -dev-no-store-token and a private HOME keep the dev server from writing a token helper file.
	v := exec.CommandContext(ctx, vault, "server", "-dev", "-dev-no-store-token", "-dev-listen-address="+addr, "-dev-root-token-id="+credential)
	v.Env = append(nativeEnv(), "HOME="+t.TempDir())
	if err = v.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Process.Kill(); _ = v.Wait() }()
	client := &http.Client{Timeout: time.Second}
	request := func(method, path string, body io.Reader) (map[string]any, error) {
		req, e := http.NewRequestWithContext(ctx, method, "http://"+addr+"/v1/"+path, body)
		if e != nil {
			return nil, e
		}
		req.Header.Set("X-Vault-Token", credential)
		resp, e := client.Do(req)
		if e != nil {
			return nil, e
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			return nil, fmt.Errorf("Vault HTTP %d", resp.StatusCode)
		}
		var out map[string]any
		if resp.StatusCode != 204 {
			e = json.NewDecoder(resp.Body).Decode(&out)
		}
		return out, e
	}
	for {
		if _, err = request("GET", "sys/health", nil); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("Vault startup timed out")
		case <-time.After(100 * time.Millisecond):
		}
	}
	if _, err = request("POST", "sys/mounts/karakoram", strings.NewReader(`{"type":"kv","options":{"version":"2"}}`)); err != nil {
		t.Fatal(err)
	}
	plugin := filepath.Join(root, "plugin")
	launcher := filepath.Join(root, "launcher")
	data := filepath.Join(root, "data")
	for _, dir := range []string{plugin, launcher, data} {
		if err = os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(filepath.Join(server, "lib", "plugin"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() == "component_keyring_vault.cnf" {
			continue
		}
		if err = os.Symlink(filepath.Join(server, "lib", "plugin", entry.Name()), filepath.Join(plugin, entry.Name())); err != nil {
			t.Fatal(err)
		}
	}
	binary := filepath.Join(launcher, "mysqld")
	if err = os.Symlink(filepath.Join(server, "bin", "mysqld"), binary); err != nil {
		t.Fatal(err)
	}
	write := func(name string, b []byte) {
		t.Helper()
		if e := os.WriteFile(name, b, 0600); e != nil {
			t.Fatal(e)
		}
	}
	write(binary+".my", []byte(`{"components":"file://component_keyring_vault"}`))
	config, _ := json.Marshal(map[string]any{"vault_url": "http://" + addr, "secret_mount_point": "karakoram", "secret_mount_point_version": "AUTO", "token": credential})
	write(filepath.Join(plugin, "component_keyring_vault.cnf"), config)
	socket := filepath.Join(root, "mysql.sock")
	cnf := filepath.Join(root, "my.cnf")
	write(cnf, []byte("[mysqld]\nbasedir="+server+"\ndatadir="+data+"\nplugin-dir="+plugin+"\nsocket="+socket+"\npid-file="+filepath.Join(root, "mysql.pid")+"\nlog-error="+filepath.Join(root, "mysql.log")+"\nskip-networking\nmysqlx=OFF\nserver-id=1\nlog-bin=binlog\ngtid-mode=ON\nenforce-gtid-consistency=ON\nbinlog-encryption=ON\ninnodb-buffer-pool-size=32M\n"))
	init := exec.CommandContext(ctx, binary, "--defaults-file="+cnf, "--initialize-insecure")
	init.Env = nativeEnv()
	if err = init.Run(); err != nil {
		t.Fatal("mysqld initialization failed", err)
	}
	daemon := exec.CommandContext(ctx, binary, "--defaults-file="+cnf)
	daemon.Env = nativeEnv()
	if err = daemon.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = daemon.Process.Kill(); _ = daemon.Wait() }()
	sql := func(query string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, filepath.Join(server, "bin", "mysql"), "--socket="+socket, "--user=root", "--batch", "--skip-column-names", "-e", query)
		cmd.Env = nativeEnv()
		return cmd.Output()
	}
	for {
		if _, err = sql("SELECT 1"); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("mysqld startup timed out")
		case <-time.After(100 * time.Millisecond):
		}
	}
	status, err := sql("SHOW BINARY LOG STATUS")
	if err != nil {
		t.Fatal("binlog status failed", err)
	}
	fields := strings.Fields(string(status))
	if len(fields) == 0 || !binlogName.MatchString(fields[0]) {
		t.Fatal("invalid native binlog status")
	}
	if _, err = sql("CREATE DATABASE decrypt_test; CREATE TABLE decrypt_test.rows_test(id INT, v TEXT); INSERT INTO decrypt_test.rows_test VALUES(1,'binlog-native-marker'); FLUSH BINARY LOGS"); err != nil {
		t.Fatal("test SQL failed", err)
	}
	runtime := &binlogTestRuntime{lookup: func(mount, path string, version int) (map[string]any, bool) {
		out, e := request("GET", mount+"/data/"+path, nil)
		if e != nil {
			return nil, false
		}
		envelope, ok := out["data"].(map[string]any)
		if !ok {
			return nil, false
		}
		value, ok := envelope["data"].(map[string]any)
		return value, ok
	}}
	file, err := os.Open(filepath.Join(data, fields[0]))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var magic [4]byte
	if _, err = file.ReadAt(magic[:], 0); err != nil || !bytes.Equal(magic[:], []byte{0xfd, 'b', 'i', 'n'}) {
		t.Fatal("native binlog is not encrypted", err)
	}
	reader, err := decryptBinlog(ctx, file, runtime)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, filepath.Join(server, "bin", "mysqlbinlog"), "--base64-output=DECODE-ROWS", "--verbose", "-")
	cmd.Env = nativeEnv()
	cmd.Stdin = reader
	decoded, err := cmd.Output()
	if err != nil {
		t.Fatal("mysqlbinlog stdin failed", err)
	}
	if !bytes.Contains(decoded, []byte("binlog-native-marker")) {
		t.Fatal("native row missing from decrypted stream")
	}
	// Exercise the archive call site with the same real encrypted file.
	if _, err = decodeBinlog(t.Context(), myspec.Spec{ServerDir: server}, file.Name(), runtime); err != nil {
		t.Fatal(err)
	}
}
