// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/agent/supabase/initsql"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/jackc/pgx/v5"
)

type nativeTDEStore struct {
	mu      sync.Mutex
	records map[string][]keybroker.Version
}

func (s *nativeTDEStore) Put(_ context.Context, _, path string, version int, cas *int, data []byte) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	values := s.records[path]
	if version != len(values)+1 || cas != nil && *cas != len(values) {
		return time.Time{}, keybroker.ErrConflict
	}
	now := time.Now().UTC()
	s.records[path] = append(values, keybroker.Version{Version: version, Data: append([]byte(nil), data...), CreatedAt: now})
	return now, nil
}
func (s *nativeTDEStore) Fetch(_ context.Context, _, path string) ([]keybroker.Version, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	values := append([]keybroker.Version(nil), s.records[path]...)
	for i := range values {
		values[i].Data = append([]byte(nil), values[i].Data...)
	}
	return values, nil
}
func (s *nativeTDEStore) List(_ context.Context, _ string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	paths := make([]string, 0, len(s.records))
	for path := range s.records {
		paths = append(paths, path)
	}
	return paths, nil
}
func (s *nativeTDEStore) Delete(_ context.Context, _, path string, versions []int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, v := range versions {
		if v < 1 || v > len(s.records[path]) {
			return errors.New("unknown version")
		}
		now := time.Now().UTC()
		s.records[path][v-1].DeletedAt = &now
	}
	return nil
}

// TestNativeEncryptedBootstrap exercises exactly the rendered first-start guard,
// broker TLS protocol, private bootstrap SQL and subsequent encrypted startup.
func TestNativeEncryptedBootstrap(t *testing.T) {
	bin := os.Getenv("KARAKORAM_TEST_PGTDE_BIN")
	if bin == "" {
		t.Skip("KARAKORAM_TEST_PGTDE_BIN is not set")
	}
	major := nativeEncryptionMajor(t, bin)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	dir, err := os.MkdirTemp("", "pg-tde-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	p := dataPaths(dir)
	for _, path := range []string{p.root, p.socket} {
		if err = os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	certificate, ca, err := keybroker.NewEphemeralTLS()
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	broker := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: "disposable-native-access", Certificate: certificate}, &nativeTDEStore{records: map[string][]keybroker.Version{}}, nil)
	defer broker.Close()
	go func() { _ = broker.Serve(ln) }()
	s := encryptedSpec()
	s.BinDir = bin
	s.Major = major
	s.ListenHost = ""
	s.Postgres.ClientCIDRs = nil
	s.Encryption.BrokerURL = "https://" + ln.Addr().String()
	s.Encryption.CAFile = filepath.Join(p.root, "broker-ca.pem")
	s.Encryption.TokenFile = filepath.Join(p.root, "broker-access")
	for path, body := range map[string][]byte{s.Encryption.CAFile: ca, s.Encryption.TokenFile: []byte("disposable-native-access")} {
		if err = os.WriteFile(path, body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	files, err := render(s, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	files = append(files, renderedFile{"bootstrap-initdb.sh", renderInitDBGuard(s, p), true})
	for _, file := range files {
		mode := os.FileMode(0600)
		if file.executable {
			mode = 0700
		}
		if err = os.WriteFile(filepath.Join(p.root, file.name), []byte(file.content), mode); err != nil {
			t.Fatal(err)
		}
	}
	run := func(binary string, args ...string) {
		t.Helper()
		out, err := exec.CommandContext(ctx, binary, args...).CombinedOutput()
		if err != nil {
			message, _ := encryptionBootstrapFailure(p)
			t.Fatalf("%s: %v\n%s\n%s", filepath.Base(binary), err, out, message)
		}
	}
	password := filepath.Join(p.root, "initdb.password")
	if err = os.WriteFile(password, []byte(s.Superuser.Password), 0600); err != nil {
		t.Fatal(err)
	}
	// Patroni invokes this wrapper with its own native initdb arguments.
	run("/bin/sh", filepath.Join(p.root, "bootstrap-initdb.sh"), "-D", p.pgdata, "-U", s.Superuser.Username, "--pwfile="+password, "--auth=scram-sha-256", "--data-checksums")
	if err = os.Remove(password); err != nil {
		t.Fatal(err)
	}
	// Resume after SQL completed but before its receipt became durable.
	if err = os.Remove(filepath.Join(p.root, "encryption-bootstrap.json")); err != nil {
		t.Fatal(err)
	}
	if err = beginEncryptionBootstrap(s, p); err != nil {
		t.Fatal(err)
	}
	t.Run("native-failure-diagnostics", func(t *testing.T) {
		sqlPath := filepath.Join(p.root, "encryption-bootstrap.sql")
		original, err := os.ReadFile(sqlPath)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := os.WriteFile(sqlPath, original, 0600); err != nil {
				t.Fatal(err)
			}
			if err := clearEncryptionBootstrapPending(p); err != nil {
				t.Fatal(err)
			}
			if err := beginEncryptionBootstrap(s, p); err != nil {
				t.Fatal(err)
			}
		})
		if err = os.WriteFile(sqlPath, []byte("SELECT pg_tde_native_missing();\n"), 0600); err != nil {
			t.Fatal(err)
		}
		err = initializeEncryption(ctx, s, p)
		var retry *agent.RetryableApplyError
		if err == nil || errors.As(err, &retry) || !strings.Contains(err.Error(), "SQLSTATE 42883") || !strings.Contains(err.Error(), "category=required-pg_tde-api-unavailable") || strings.Contains(err.Error(), "pg_tde_native_missing") {
			t.Fatalf("missing native API did not produce terminal diagnostic: %v", err)
		}
		// A repaired rendering resets the failed-attempt receipt.
		if err = os.Remove(filepath.Join(p.root, "encryption-bootstrap.exit")); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(sqlPath, []byte("DO $$ BEGIN RAISE EXCEPTION 'broker temporarily unavailable'; END $$;\n"), 0600); err != nil {
			t.Fatal(err)
		}
		err = initializeEncryption(ctx, s, p)
		if !errors.As(err, &retry) || !strings.Contains(err.Error(), "category=native-bootstrap-error") || !strings.Contains(err.Error(), "SQLSTATE P0001") || strings.Contains(err.Error(), "broker temporarily unavailable") {
			t.Fatalf("transient native error was terminal or silent: %v", err)
		}
		if err = os.WriteFile(sqlPath, original, 0600); err != nil {
			t.Fatal(err)
		}
	})
	if err = initSingle(ctx, nil, s, p); err != nil {
		t.Fatal(err)
	}
	ctl := filepath.Join(bin, "pg_ctl")
	defer func() { _ = exec.Command(ctl, "-D", p.pgdata, "-m", "immediate", "-w", "stop").Run() }()
	// The public start already has WAL encryption enabled; no role can write in
	// the private bootstrap process, which has been cleanly stopped by the guard.
	run(ctl, "-D", p.pgdata, "-l", filepath.Join(p.root, "postgres.log"), "-o", "-c config_file="+filepath.Join(p.root, "postgresql.conf")+" -c listen_addresses=", "-w", "start")
	config, err := pgx.ParseConfig("")
	if err != nil {
		t.Fatal(err)
	}
	config.Host = p.socket
	config.Port = 5432
	config.User = s.Superuser.Username
	config.Password = s.Superuser.Password
	config.Database = "postgres"
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, sql := range []string{"CREATE TABLE encrypted_probe(value text)", "INSERT INTO encrypted_probe VALUES ('native_encryption_row_marker')", "CHECKPOINT"} {
		if _, err = conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	var encrypted bool
	if err = conn.QueryRow(ctx, "SELECT pg_tde_is_encrypted('encrypted_probe'::regclass)").Scan(&encrypted); err != nil || !encrypted {
		t.Fatal("table not encrypted", err)
	}
	var wal string
	if err = conn.QueryRow(ctx, "SHOW pg_tde.wal_encrypt").Scan(&wal); err != nil || wal != "on" {
		t.Fatal("WAL encryption disabled", err)
	}
	for range 2 {
		if err = initsql.Apply(ctx, conn, initsql.Plan([]string{"auth", "storage", "realtime", "pooler", "analytics"}, nil), nil); err != nil {
			t.Fatal("encrypted Supabase bootstrap", err)
		}
	}
	privateCfg := conn.Config().Copy()
	privateCfg.Database = "_supabase"
	private, err := pgx.ConnectConfig(ctx, privateCfg)
	if err != nil {
		t.Fatal(err)
	}
	var inherited int
	if err = private.QueryRow(ctx, "SELECT count(*) FROM pg_extension WHERE extname='pg_tde'").Scan(&inherited); err != nil || inherited != 1 {
		t.Fatal("private Supabase database missing pg_tde", err)
	}
	private.Close(ctx)
	if _, err = conn.Exec(ctx, "CREATE DATABASE application_probe TEMPLATE template0"); err != nil {
		t.Fatal(err)
	}
	appCfg := conn.Config().Copy()
	appCfg.Database = "application_probe"
	app, err := pgx.ConnectConfig(ctx, appCfg)
	if err != nil {
		t.Fatal(err)
	}
	var extensions int
	if err = app.QueryRow(ctx, "SELECT count(*) FROM pg_extension WHERE extname='pg_tde'").Scan(&extensions); err != nil || extensions != 1 {
		t.Fatal("application database did not inherit pg_tde", err)
	}
	app.Close(ctx)
	if err = bootstrapRoles(ctx, conn, s); err != nil {
		t.Fatal(err)
	}
	metadataConfig := config.Copy()
	metadataConfig.User, metadataConfig.Password = s.Replication.Username, s.Replication.Password
	metadata, err := pgx.ConnectConfig(ctx, metadataConfig)
	if err != nil {
		t.Fatal(err)
	}
	var metadataFiles int
	if err = metadata.QueryRow(ctx, "SELECT count(*) FROM _karakoram.tde_bootstrap_files()").Scan(&metadataFiles); err != nil || metadataFiles < 3 {
		t.Fatal("replication cannot fetch encrypted bootstrap metadata", err)
	}
	metadata.Close(ctx)
	replicaDir, err := os.MkdirTemp("", "pg-tde-replica-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(replicaDir)
	rp := dataPaths(replicaDir)
	for _, path := range []string{rp.root, rp.socket} {
		if err = os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	rs := s
	tde := *s.Encryption
	rs.Encryption = &tde
	rs.Encryption.TokenFile = filepath.Join(rp.root, "broker-access")
	rs.Encryption.CAFile = filepath.Join(rp.root, "broker-ca.pem")
	replicaFiles, err := render(rs, rp, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range replicaFiles {
		mode := os.FileMode(0600)
		if file.executable {
			mode = 0700
		}
		if err = os.WriteFile(filepath.Join(rp.root, file.name), []byte(file.content), mode); err != nil {
			t.Fatal(err)
		}
	}
	for path, body := range map[string][]byte{rs.Encryption.CAFile: ca, rs.Encryption.TokenFile: []byte("disposable-native-access")} {
		if err = os.WriteFile(path, body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err = beginEncryptionBootstrap(rs, rp); err != nil {
		t.Fatal(err)
	}
	seed := exec.CommandContext(ctx, filepath.Join(rp.root, "pg_tde_basebackup"), "--pgdata="+rp.pgdata, "-X", "stream", "--checkpoint=fast", "-R", "--dbname=host="+p.socket+" user="+s.Replication.Username+" password="+s.Replication.Password)
	if output, err := seed.CombinedOutput(); err != nil {
		t.Fatalf("encrypted replica seeding: %v\n%s", err, output)
	}
	if _, err = os.Stat(filepath.Join(rp.root, encryptionBootstrapReceipt)); err != nil {
		t.Fatal("physical replica seed omitted encryption receipt", err)
	}
	if _, err = os.Stat(filepath.Join(rp.root, encryptionBootstrapPending)); !os.IsNotExist(err) {
		t.Fatal("physical replica seed retained local initdb provenance", err)
	}
	defer func() { _ = exec.Command(ctl, "-D", rp.pgdata, "-m", "immediate", "-w", "stop").Run() }()
	run(ctl, "-D", rp.pgdata, "-l", filepath.Join(rp.root, "postgres.log"), "-o", "-c config_file="+filepath.Join(rp.root, "postgresql.conf")+" -c listen_addresses=", "-w", "start")
	replicaConfig := config.Copy()
	replicaConfig.Host = rp.socket
	replica, err := pgx.ConnectConfig(ctx, replicaConfig)
	if err != nil {
		t.Fatal("relocated encrypted replica startup", err)
	}
	var startedBefore, startedAfter time.Time
	if err = replica.QueryRow(ctx, "SELECT pg_postmaster_start_time()").Scan(&startedBefore); err != nil {
		t.Fatal(err)
	}
	if err = initializeEncryption(ctx, rs, rp); err != nil {
		t.Fatal("physical replica triggered local encryption bootstrap", err)
	}
	if err = replica.QueryRow(ctx, "SELECT pg_postmaster_start_time()").Scan(&startedAfter); err != nil || !startedBefore.Equal(startedAfter) {
		t.Fatal("physical replica restarted during encryption resumption", err)
	}
	var replicated int
	if err = replica.QueryRow(ctx, "SELECT count(*) FROM encrypted_probe").Scan(&replicated); err != nil || replicated != 1 {
		t.Fatal("relocated replica lost encrypted data", err)
	}
	replica.Close(ctx)
	run(ctl, "-D", rp.pgdata, "-m", "fast", "-w", "stop")
	if _, err = conn.Exec(ctx, principalSQL("native-rotation")); err != nil {
		t.Fatal("online rotation", err)
	}
	conn.Close(ctx)
	run(ctl, "-D", p.pgdata, "-m", "fast", "-w", "stop")
	for _, root := range []string{filepath.Join(p.pgdata, "base"), filepath.Join(p.pgdata, "pg_wal"), filepath.Join(rp.pgdata, "base"), filepath.Join(rp.pgdata, "pg_wal")} {
		if err = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				return nil
			}
			data, err := os.ReadFile(path)
			if err == nil && strings.Contains(string(data), "native_encryption_row_marker") {
				t.Errorf("plaintext marker in %s", filepath.Base(path))
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	run(ctl, "-D", p.pgdata, "-l", filepath.Join(p.root, "postgres.log"), "-o", "-c config_file="+filepath.Join(p.root, "postgresql.conf")+" -c listen_addresses=", "-w", "start")
	conn, err = pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var count int
	if err = conn.QueryRow(ctx, "SELECT count(*) FROM encrypted_probe").Scan(&count); err != nil || count != 1 {
		t.Fatal("encrypted data lost after restart", err)
	}
	conn.Close(ctx)
	run(ctl, "-D", p.pgdata, "-m", "fast", "-w", "stop")
	if err = broker.Close(); err != nil {
		t.Fatal(err)
	}
	if err = exec.CommandContext(ctx, ctl, "-D", p.pgdata, "-l", filepath.Join(p.root, "postgres.log"), "-o", "-c config_file="+filepath.Join(p.root, "postgresql.conf")+" -c listen_addresses=", "-t", "10", "-w", "start").Run(); err == nil {
		t.Fatal("encrypted PostgreSQL started without its key broker")
	}
}

func nativeEncryptionMajor(t *testing.T, bin string) int {
	t.Helper()
	want, err := strconv.Atoi(os.Getenv("KARAKORAM_TEST_PG_MAJOR"))
	if err != nil || want != 17 && want != 18 {
		t.Fatal("KARAKORAM_TEST_PG_MAJOR must explicitly select 17 or 18")
	}
	out, err := exec.CommandContext(t.Context(), filepath.Join(bin, "postgres"), "--version").CombinedOutput()
	if err != nil || !strings.HasPrefix(strings.TrimSpace(string(out)), "postgres (PostgreSQL) "+strconv.Itoa(want)+".") {
		t.Fatalf("required PostgreSQL major %d: %v: %s", want, err, out)
	}
	t.Logf("native runtime: %s", strings.TrimSpace(string(out)))
	return want
}
