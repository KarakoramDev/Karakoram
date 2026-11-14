//go:build integration

// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package mysql

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
)

// The broker remains real; this store is the native fixture's in-memory durable
// boundary, retaining every engine-created version, including tombstones.
type nativeEncryptionStore struct {
	mu   sync.Mutex
	keys map[string][]keybroker.Version
}

func (s *nativeEncryptionStore) Put(_ context.Context, _, path string, version int, _ *int, data []byte) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	created := time.Now().UTC()
	s.keys[path] = append(s.keys[path], keybroker.Version{Version: version, Data: append([]byte(nil), data...), CreatedAt: created})
	return created, nil
}
func (s *nativeEncryptionStore) Delete(_ context.Context, _, path string, versions []int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	for i := range s.keys[path] {
		for _, version := range versions {
			if s.keys[path][i].Version == version {
				s.keys[path][i].DeletedAt = &now
			}
		}
	}
	return nil
}
func (s *nativeEncryptionStore) Fetch(_ context.Context, _, path string) ([]keybroker.Version, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := append([]keybroker.Version(nil), s.keys[path]...)
	for i := range result {
		result[i].Data = append([]byte(nil), result[i].Data...)
	}
	return result, nil
}

func (s *nativeEncryptionStore) List(context.Context, string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	paths := make([]string, 0, len(s.keys))
	for path := range s.keys {
		paths = append(paths, path)
	}
	return paths, nil
}

func TestNativeMySQLEncryption(t *testing.T) {
	bin := os.Getenv("KARAKORAM_MYSQL_BIN_DIR")
	if bin == "" {
		t.Skip("set KARAKORAM_MYSQL_BIN_DIR for real encrypted MySQL integration")
	}
	dir := nativeTestDir(t)
	// Hardlinks avoid copying the large runtime. All generated configuration
	// uses atomic rename, never modifying any upstream hardlinked binary/file.
	server := filepath.Join(dir, "server")
	copy := exec.Command("cp", "-al", filepath.Dir(bin)+"/.", server)
	if err := copy.Run(); err != nil {
		t.Fatalf("hardlink native artifact (select scratch on the same filesystem): %v", err)
	}
	s := coreTestSpec()
	s.Encrypted = true
	s.ServerDir = server
	s.CAPEM, *s.ServerCert = coreTLS(t)
	t.Setenv("KARAKORAM_MYSQL_PORT", fmt.Sprint(nativeTestPort(t)))
	p := dataPaths(dir)
	for _, directory := range []string{p.root, p.run, p.data} {
		if err := privateDir(directory); err != nil {
			t.Fatal(err)
		}
	}
	cert, ca, err := keybroker.NewEphemeralTLS()
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, "broker-ca.pem")
	if err := os.WriteFile(caFile, ca, 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	store := &nativeEncryptionStore{keys: make(map[string][]keybroker.Version)}
	broker := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: "native-ephemeral", Certificate: cert}, store, nil)
	brokerDone := make(chan error, 1)
	go func() { brokerDone <- broker.Serve(listener) }()
	t.Cleanup(func() { _ = broker.Close(); <-brokerDone })
	if err := writeKeyringConfig(s, "https://"+listener.Addr().String(), caFile, "native-ephemeral"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if err := initialize(ctx, s, p); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{"my.cnf": renderConfig(s, p), "startup.sql": renderStartup(s, p, true), "ca.pem": s.CAPEM, "server-cert.pem": s.ServerCert.CertPEM, "server-key.pem": s.ServerCert.KeyPEM}
	for name, data := range files {
		if err := durableText(filepath.Join(p.root, name), data); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(ctx, filepath.Join(server, "bin/mysqld"), "--defaults-file="+p.config)
	cmd.Env = nativeEnv()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			_ = cmd.Process.Kill()
			<-done
		}
	})
	db, err := waitLocal(ctx, s, p)
	if err != nil {
		t.Fatal("encrypted startup failed", err)
	}
	defer db.Close()
	for _, query := range []string{"CREATE DATABASE encproof", "CREATE TABLE encproof.rows (id INT PRIMARY KEY, value VARCHAR(128))", "INSERT INTO encproof.rows VALUES (1,'encrypted-native-row-marker-283746')"} {
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"mysql", "innodb_system", "encproof/rows"} {
		var encrypted string
		if err := db.QueryRowContext(ctx, "SELECT ENCRYPTION FROM INFORMATION_SCHEMA.INNODB_TABLESPACES WHERE NAME=?", name).Scan(&encrypted); err != nil || encrypted != "Y" {
			t.Fatalf("tablespace %s encryption=%s: %v", name, encrypted, err)
		}
	}
	for _, statement := range encryptionRotationStatements(s) {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.ExecContext(ctx, "SET GLOBAL innodb_fast_shutdown=0"); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	_ = cmd.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-done:
		stopped = true
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("encrypted server did not stop")
	}
	if err := filepath.WalkDir(p.data, func(path string, entry os.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(raw, []byte("encrypted-native-row-marker-283746")) {
			return fmt.Errorf("plaintext row marker in %s", entry.Name())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := durableText(filepath.Join(p.root, "startup.sql"), renderStartup(s, p, false)); err != nil {
		t.Fatal(err)
	}
	cmd = exec.CommandContext(ctx, filepath.Join(server, "bin/mysqld"), "--defaults-file="+p.config)
	cmd.Env = nativeEnv()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stopped = false
	go func() { done <- cmd.Wait() }()
	db, err = waitLocal(ctx, s, p)
	if err != nil {
		t.Fatal("encrypted restart failed", err)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM encproof.rows").Scan(&count); err != nil || count != 1 {
		t.Fatal("encrypted restart lost rows", err)
	}
	_ = db.Close()
	_ = cmd.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-done:
		stopped = true
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("encrypted restarted server did not stop")
	}
	_ = broker.Close()
	cmd = exec.CommandContext(ctx, filepath.Join(server, "bin/mysqld"), "--defaults-file="+p.config)
	cmd.Env = nativeEnv()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stopped = false
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		stopped = true
		if err == nil {
			t.Fatal("encrypted server started without its broker")
		}
	case <-ctx.Done():
		t.Fatal("encrypted server did not fail closed without broker")
	}
	t.Log("real key broker over TLS: initialize, encrypted system/user tablespaces, online rotation, marker scan, restart retention and unavailable-broker fail-closed passed")
}
