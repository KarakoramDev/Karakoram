//go:build integration

// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
)

// Percona 8.4 encrypts filesort files with encrypt_tmp_files and session/global
// temporary tablespaces with innodb_temp_tablespace_encrypt:
// https://docs.percona.com/percona-server/8.4/encrypt-temporary-files.html
// Scan open, unlinked files while a deliberately backpressured result is live;
// scanning only directory entries misses filesort's immediately unlinked files.
func TestNativeMySQLTempFileEncryption(t *testing.T) {
	bin := os.Getenv("KARAKORAM_MYSQL_BIN_DIR")
	if bin == "" {
		t.Skip("set KARAKORAM_MYSQL_BIN_DIR for native temporary-file encryption")
	}
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%t", encrypted), func(t *testing.T) {
			dir := nativeTestDir(t)
			server := filepath.Join(dir, "server")
			if err := exec.Command("cp", "-al", filepath.Dir(bin)+"/.", server).Run(); err != nil {
				t.Fatal(err)
			}
			s := coreTestSpec()
			s.Encrypted, s.ServerDir, s.BufferPoolBytes = encrypted, server, 8<<20
			s.CAPEM, *s.ServerCert = coreTLS(t)
			t.Setenv("KARAKORAM_MYSQL_PORT", fmt.Sprint(nativeTestPort(t)))
			p := dataPaths(dir)
			tmp := filepath.Join(dir, "tmp")
			for _, path := range []string{p.root, p.run, p.data, tmp} {
				if err := privateDir(path); err != nil {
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
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			broker := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: "native-temp-test", Certificate: cert}, &backupNativeStore{values: map[string][]keybroker.Version{}}, nil)
			brokerDone := make(chan error, 1)
			go func() { brokerDone <- broker.Serve(ln) }()
			t.Cleanup(func() { _ = broker.Close(); <-brokerDone })
			if encrypted {
				if err := writeKeyringConfig(s, "https://"+ln.Addr().String(), caFile, "native-temp-test"); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
			defer cancel()
			if err := initialize(ctx, s, p); err != nil {
				t.Fatal(err)
			}
			config := renderConfig(s, p) + "tmpdir=" + optionQuote(tmp) + "\ninnodb_tmpdir=" + optionQuote(tmp) + "\n"
			// Unencrypted control explicitly disables both options and the inherited
			// table default; all remaining configuration and workloads are identical.
			if !encrypted {
				config += "encrypt_tmp_files=OFF\ninnodb_temp_tablespace_encrypt=OFF\ndefault_table_encryption=OFF\n"
			}
			for name, text := range map[string]string{"my.cnf": config, "startup.sql": renderStartup(s, p, true), "ca.pem": s.CAPEM, "server-cert.pem": s.ServerCert.CertPEM, "server-key.pem": s.ServerCert.KeyPEM} {
				if err := durableText(filepath.Join(p.root, name), text); err != nil {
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
			defer func() {
				_ = cmd.Process.Signal(syscall.SIGTERM)
				select {
				case <-done:
				case <-time.After(15 * time.Second):
					_ = cmd.Process.Kill()
					<-done
				}
			}()
			db, err := waitLocal(ctx, s, p)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			execute := func(q string) {
				t.Helper()
				if _, err := conn.ExecContext(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			var tmpOption, tableOption int
			var actualTmp string
			if err := conn.QueryRowContext(ctx, "SELECT @@encrypt_tmp_files,@@innodb_temp_tablespace_encrypt,@@tmpdir").Scan(&tmpOption, &tableOption, &actualTmp); err != nil {
				t.Fatal(err)
			}
			if (tmpOption == 1) != encrypted || (tableOption == 1) != encrypted || actualTmp != tmp {
				t.Fatal("temporary encryption configuration mismatch")
			}
			marker := []byte("KK_NATIVE_TEMP_PRIVATE_93847265")
			execute("CREATE DATABASE tmpproof")
			execute("CREATE TABLE tmpproof.source (id INT PRIMARY KEY, payload VARCHAR(2048) CHARACTER SET latin1 NOT NULL)")
			execute("INSERT INTO tmpproof.source VALUES (0,CONCAT('" + string(marker) + "',REPEAT('x',1900)))")
			for n := 1; n < 32768; n *= 2 {
				execute(fmt.Sprintf("INSERT INTO tmpproof.source SELECT id+%d,CONCAT('%s',LPAD(id+%d,10,'0'),REPEAT('x',1900)) FROM tmpproof.source", n, marker, n))
			}
			execute("SET SESSION sort_buffer_size=32768")
			var before, after uint64
			if err := db.QueryRowContext(ctx, "SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME='Sort_merge_passes'").Scan(&before); err != nil {
				t.Fatal(err)
			}
			rows, err := conn.QueryContext(ctx, "SELECT payload FROM tmpproof.source ORDER BY payload DESC")
			if err != nil {
				t.Fatal(err)
			}
			if !rows.Next() {
				t.Fatal("filesort produced no first row", rows.Err())
			}
			var first string
			if err := rows.Scan(&first); err != nil {
				t.Fatal(err)
			}
			// database/sql streams rows; stop consuming after the first. The remaining
			// ~64 MiB exceed socket buffers, keeping the merge input descriptors open.
			if err := db.QueryRowContext(ctx, "SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME='Sort_merge_passes'").Scan(&after); err != nil {
				t.Fatal(err)
			}
			if after <= before {
				t.Fatal("filesort did not spill")
			}
			paths := tempNativeOpenFiles(t, cmd.Process.Pid, tmp)
			files, hits := tempNativeScan(t, paths, marker)
			t.Logf("filesort encrypted=%t scanned=%d marker_hits=%d merge_passes=%d", encrypted, files, hits, after-before)
			if files == 0 || encrypted && hits != 0 || !encrypted && hits == 0 {
				t.Fatal("filesort scan failed or positive control inconclusive")
			}
			if err := rows.Close(); err != nil {
				t.Fatal(err)
			}
			execute("CREATE TEMPORARY TABLE tmpproof.session_rows (id INT PRIMARY KEY,payload VARCHAR(2048) CHARACTER SET latin1) ENGINE=InnoDB")
			execute("INSERT INTO tmpproof.session_rows SELECT * FROM tmpproof.source")
			// The temporary table exceeds the 8 MiB pool several times; reading the
			// persistent source again evicts remaining dirty temporary-table pages.
			var length uint64
			if err := conn.QueryRowContext(ctx, "SELECT SUM(LENGTH(payload)) FROM tmpproof.source").Scan(&length); err != nil {
				t.Fatal(err)
			}
			if length < 32<<20 {
				t.Fatal("insufficient eviction workload")
			}
			paths, err = filepath.Glob(filepath.Join(p.data, "#innodb_temp", "*.ibt"))
			if err != nil {
				t.Fatal(err)
			}
			if len(paths) == 0 {
				t.Fatal("no session temporary tablespaces")
			}
			files, hits = tempNativeScan(t, paths, marker)
			t.Logf("#innodb_temp encrypted=%t scanned=%d marker_hits=%d", encrypted, files, hits)
			if encrypted && hits != 0 || !encrypted && hits == 0 {
				t.Fatal("InnoDB temporary scan failed or positive control inconclusive")
			}
			files, hits = tempNativeScan(t, []string{filepath.Join(p.data, "ibtmp1")}, marker)
			t.Logf("ibtmp1 encrypted=%t scanned=%d marker_hits=%d", encrypted, files, hits)
			if files != 1 || encrypted && hits != 0 || !encrypted && hits == 0 {
				t.Fatal("global temporary tablespace scan failed or positive control inconclusive")
			}
		})
	}
}

func tempNativeOpenFiles(t *testing.T, pid int, tmp string) []string {
	t.Helper()
	fdDir := fmt.Sprintf("/proc/%d/fd", pid)
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	for _, entry := range entries {
		path := filepath.Join(fdDir, entry.Name())
		target, err := os.Readlink(path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(target, tmp+string(os.PathSeparator)) {
			paths = append(paths, path)
		}
	}
	if err := filepath.WalkDir(tmp, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			paths = append(paths, path)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return paths
}

// Bound memory use and preserve overlap so markers crossing read boundaries
// are counted. Open descriptors are read independently, without moving mysqld's
// shared file offsets (opening /proc/PID/fd creates a separate file description).
func tempNativeScan(t *testing.T, paths []string, marker []byte) (files, hits int) {
	t.Helper()
	buf := make([]byte, 128<<10)
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		info, err := f.Stat()
		if err != nil {
			f.Close()
			t.Fatal(err)
		}
		if !info.Mode().IsRegular() {
			f.Close()
			continue
		}
		files++
		carry := 0
		for {
			n, err := f.Read(buf[carry:])
			size := carry + n
			hits += bytes.Count(buf[:size], marker)
			if err != nil {
				if err != io.EOF {
					f.Close()
					t.Fatal(err)
				}
				break
			}
			carry = min(len(marker)-1, size)
			copy(buf, buf[size-carry:size])
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return files, hits
}
