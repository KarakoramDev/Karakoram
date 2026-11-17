// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"github.com/jackc/pgx/v5"
)

// TestNativeEncryptedRestore runs the deployed pgBackRest version, not whichever
// binary happens to be on PATH. Only executable and test-listener relocation is
// applied; repository encryption, restore arguments and shell logic are unchanged.
func TestNativeEncryptedRestore(t *testing.T) {
	testNativeEncryptedRestore(t, false)
}

func TestNativeEncryptedHARestoreSeed(t *testing.T) {
	testNativeEncryptedRestore(t, true)
}

func testNativeEncryptedRestore(t *testing.T, ha bool) {
	pgbackrest := os.Getenv("KARAKORAM_TEST_PGBACKREST_260_BIN")
	if pgbackrest == "" {
		t.Skip("KARAKORAM_TEST_PGBACKREST_260_BIN is not set")
	}
	bin, weed := os.Getenv("KARAKORAM_TEST_PGTDE_BIN"), os.Getenv("KARAKORAM_TEST_SEAWEED_BIN")
	if !filepath.IsAbs(pgbackrest) || !filepath.IsAbs(bin) || !filepath.IsAbs(weed) {
		t.Fatal("native restore requires absolute pinned pgBackRest, pg_tde and SeaweedFS paths")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	major := nativeEncryptionMajor(t, bin)
	defer cancel()
	version, err := exec.CommandContext(ctx, pgbackrest, "version").CombinedOutput()
	if err != nil || strings.TrimSpace(string(version)) != "pgBackRest 2.60.0" {
		t.Fatalf("required pgBackRest 2.60.0: %v: %s", err, version)
	}
	// Keep socket paths below the Unix-domain socket length limit.
	dir, err := os.MkdirTemp("", "pg-restore-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	s3 := nativeRestoreS3(t, ctx, weed, filepath.Join(dir, "s3"))
	var ca []byte
	var brokerURL, brokerAccess string
	if ha {
		brokerURL, ca, brokerAccess = nativeRestoreVault(t, ctx, dir)
	} else {
		certificate, brokerCA, err := keybroker.NewEphemeralTLS()
		if err != nil {
			t.Fatal(err)
		}
		ca = brokerCA
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		brokerAccess = "native-restore-access"
		broker := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: brokerAccess, Certificate: certificate}, &nativeTDEStore{records: map[string][]keybroker.Version{}}, nil)
		defer broker.Close()
		go func() { _ = broker.Serve(ln) }()
		brokerURL = "https://" + ln.Addr().String()
	}
	write := func(path, body string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), mode); err != nil {
			t.Fatal(err)
		}
	}
	materialize := func(s pgspec.Spec, p paths) {
		t.Helper()
		for _, path := range []string{p.root, p.socket} {
			if err := os.MkdirAll(path, 0700); err != nil {
				t.Fatal(err)
			}
		}
		write(s.Encryption.CAFile, string(ca), 0600)
		write(s.Encryption.TokenFile, brokerAccess, 0600)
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
			if ha {
				// Relocate the native test's listeners without changing admission.
				file.content = strings.ReplaceAll(file.content, "pg1-socket-path=", "pg1-port="+s.Postgres.Parameters["port"]+"\npg1-socket-path=")
				if file.name == "postgresql.conf" {
					file.content = strings.ReplaceAll(file.content, "port = '5432'", "port = '"+s.Postgres.Parameters["port"]+"'")
				}
				if file.name == "backup.pgpass" {
					file.content = strings.ReplaceAll(file.content, ":5432:", ":*:")
				}
			}
			write(filepath.Join(p.root, file.name), strings.ReplaceAll(file.content, "/usr/bin/pgbackrest", shellQuote(pgbackrest)), mode)
		}
	}
	makeSpec := func(p paths, entry, repositoryPath string) pgspec.Spec {
		s := encryptedSpec()
		s.Major = major
		s.BinDir, s.ListenHost = bin, ""
		s.ServerCert, s.CAPEM = nil, ""
		s.Postgres.ClientCIDRs = nil
		s.Encryption.ActiveEntry = entry
		if ha {
			s.Topology = pgspec.TopologyHA
			s.Postgres.ClientCIDRs = []string{"127.0.0.1/32"}
			s.Peers = []pgspec.Peer{{Name: "replica", Host: "replica.invalid"}}
			s.CAPEM, s.ServerCert = testTLS(t)
			s.Postgres.Parameters = map[string]string{"port": strconv.Itoa(nativeRestorePort(t))}
		}
		s.Encryption.CAFile = filepath.Join(p.root, "broker-ca.pem")
		s.Encryption.BrokerURL = brokerURL
		s.Encryption.TokenFile = filepath.Join(p.root, "broker-access")
		s.Backup = &pgspec.Backup{Repository: pgspec.Repository{S3: s3, Path: repositoryPath, Stanza: "native", EncryptionEntry: entry}, ArchiveTimeoutSeconds: 60}
		return s
	}
	command := func(s pgspec.Spec, p paths, binary string, args ...string) *exec.Cmd {
		t.Helper()
		env, err := processCipherEnv(s)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Env = append(os.Environ(), "HOME="+dir, "PGPASSFILE="+filepath.Join(p.root, "backup.pgpass"))
		cmd.Env = append(cmd.Env, env...)
		if ha {
			cmd.Env = append(cmd.Env, "PGPORT="+s.Postgres.Parameters["port"])
		}
		return cmd
	}
	run := func(s pgspec.Spec, p paths, binary string, args ...string) {
		t.Helper()
		if out, err := command(s, p, binary, args...).CombinedOutput(); err != nil {
			t.Fatalf("%s %v: %v\n%s", filepath.Base(binary), args, err, out)
		}
	}
	ctl := filepath.Join(bin, "pg_ctl")
	start := func(s pgspec.Spec, p paths) *pgx.Conn {
		t.Helper()
		listen := ""
		if ha {
			listen = "127.0.0.1"
		}
		t.Cleanup(func() { _ = exec.Command(ctl, "-D", p.pgdata, "-m", "immediate", "-w", "stop").Run() })
		log := filepath.Join(p.root, "postgres.log")
		cmd := command(s, p, ctl, "-D", p.pgdata, "-l", log, "-o", "-c config_file="+filepath.Join(p.root, "postgresql.conf")+" -c listen_addresses="+listen, "-t", "60", "-w", "start")
		if out, err := cmd.CombinedOutput(); err != nil {
			body, _ := os.ReadFile(log)
			t.Fatalf("native PostgreSQL startup: %v\n%s\n%s", err, out, body)
		}
		config, err := pgx.ParseConfig("")
		if err != nil {
			t.Fatal(err)
		}
		config.Host, config.Port = p.socket, 5432
		config.User, config.Password, config.Database = s.Superuser.Username, s.Superuser.Password, "postgres"
		if ha {
			port, err := strconv.Atoi(s.Postgres.Parameters["port"])
			if err != nil {
				t.Fatal(err)
			}
			config.Port = uint16(port)
		}
		conn, err := pgx.ConnectConfig(ctx, config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}
	sql := func(conn *pgx.Conn, query string) {
		t.Helper()
		if _, err := conn.Exec(ctx, query); err != nil {
			t.Fatal(query, err)
		}
	}
	backup := func(s pgspec.Spec, p paths, args ...string) {
		t.Helper()
		run(s, p, filepath.Join(p.root, "pgbackrest-child"), append([]string{"--config=" + filepath.Join(p.root, "pgbackrest.conf"), "--stanza=native"}, args...)...)
	}

	p := dataPaths(filepath.Join(dir, "source"))
	s := makeSpec(p, "source", "/source")
	materialize(s, p)
	password := filepath.Join(p.root, "initdb.password")
	write(password, s.Superuser.Password, 0600)
	run(s, p, "/bin/sh", filepath.Join(p.root, "bootstrap-initdb.sh"), "-D", p.pgdata, "-U", s.Superuser.Username, "--pwfile="+password, "--auth=scram-sha-256", "--data-checksums")
	conn := start(s, p)
	if err := bootstrapRoles(ctx, conn, s); err != nil {
		t.Fatal(err)
	}
	sql(conn, "CREATE TABLE public.restore_probe(id integer PRIMARY KEY, marker text)")
	sql(conn, "INSERT INTO public.restore_probe VALUES (1, 'native_backup_boundary')")
	backup(s, p, "stanza-create")
	backup(s, p, "--type=full", "--start-fast", "backup")
	// pgBackRest selects time-target backups using whole-second stop times.
	// Read the real encrypted backup's metadata and cross its next-second
	// boundary in the database clock before generating any PITR-only rows.
	info, err := command(s, p, filepath.Join(p.root, "pgbackrest-child"), "--config="+filepath.Join(p.root, "pgbackrest.conf"), "--stanza=native", "--output=json", "info").CombinedOutput()
	if err != nil {
		t.Fatalf("native backup eligibility metadata: %v\n%s", err, info)
	}
	var stanzas []infoStanza
	if err := json.Unmarshal(info, &stanzas); err != nil {
		t.Fatalf("native backup eligibility JSON: %v\n%s", err, info)
	}
	if len(stanzas) != 1 || stanzas[0].Name != "native" || len(stanzas[0].Backup) != 1 || stanzas[0].Backup[0].Type != "full" || stanzas[0].Backup[0].Timestamp.Stop <= 0 {
		t.Fatalf("expected one completed native full backup: %s", info)
	}
	stop := stanzas[0].Backup[0].Timestamp.Stop
	if _, err := conn.Exec(ctx, "SELECT pg_sleep(GREATEST(0, $1::double precision - EXTRACT(EPOCH FROM clock_timestamp())))", float64(stop+1)); err != nil {
		t.Fatal("waiting for database clock to pass native backup stop second", err)
	}
	var eligible time.Time
	if err := conn.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&eligible); err != nil || eligible.Unix() <= stop {
		t.Fatalf("database clock %s did not pass native backup stop %s: %v", eligible, time.Unix(stop, 0).UTC(), err)
	}
	t.Logf("native backup stop=%s; eligible database clock=%s", time.Unix(stop, 0).UTC().Format(time.RFC3339), eligible.UTC().Format(time.RFC3339Nano))
	// Both later rows exist only in archived WAL, never in the full backup.
	sql(conn, "INSERT INTO public.restore_probe VALUES (2, 'native_pitr_included')")
	sql(conn, "SELECT pg_create_restore_point('native_boundary')")
	var target time.Time
	if err := conn.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&target); err != nil {
		t.Fatal(err)
	}
	sql(conn, "SELECT pg_sleep(0.02)")
	sql(conn, "INSERT INTO public.restore_probe VALUES (3, 'native_pitr_excluded')")
	// check switches WAL and waits until it is actually readable from S3.
	backup(s, p, "check")
	conn.Close(ctx)
	run(s, p, ctl, "-D", p.pgdata, "-m", "fast", "-w", "stop")

	for _, tc := range []struct {
		name, targetTime, targetName string
		want                         int
	}{
		{name: "immediate", want: 1},
		{name: "time", targetTime: target.UTC().Format(time.RFC3339Nano), want: 2},
		{name: "name", targetName: "native_boundary", want: 2},
	} {
		if ha && tc.name != "immediate" {
			continue
		}
		t.Log("restore target:", tc.name)
		rp := dataPaths(filepath.Join(dir, tc.name))
		rs := makeSpec(rp, "own", "/target-"+tc.name)
		rs.Bootstrap = &pgspec.Bootstrap{Method: "restore", Generation: 7, Restore: &pgspec.Restore{Source: s.Backup.Repository, TargetTime: tc.targetTime, TargetName: tc.targetName}}
		materialize(rs, rp)
		// Exercise the complete rendered bootstrap, including the production
		// restoreArgs result, source-key child and durable completion markers.
		run(rs, rp, "/bin/sh", filepath.Join(rp.root, "bootstrap-restore.sh"))
		for _, name := range []string{encryptionBootstrapReceipt, "bootstrap-generation.json"} {
			if _, err := os.Stat(filepath.Join(rp.root, name)); err != nil {
				t.Fatal("restore completion marker", name, err)
			}
		}
		restored := start(rs, rp)
		var count, maxID int
		var encrypted, recovering bool
		// pg_ctl -w returns once hot standby accepts SQL, which can precede
		// reaching the recovery target and promotion. Observe native readiness.
		deadline := time.Now().Add(30 * time.Second)
		for {
			if err := restored.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&recovering); err != nil {
				t.Fatal(err)
			}
			if !recovering {
				break
			}
			if time.Now().After(deadline) {
				body, _ := os.ReadFile(filepath.Join(rp.root, "postgres.log"))
				t.Fatalf("restore did not reach its recovery target:\n%s", body)
			}
			time.Sleep(50 * time.Millisecond)
		}
		if err := restored.QueryRow(ctx, "SELECT count(*), max(id) FROM public.restore_probe").Scan(&count, &maxID); err != nil || count != tc.want || maxID != tc.want {
			t.Fatalf("PITR boundary: count=%d max=%d want=%d: %v", count, maxID, tc.want, err)
		}
		if err := restored.QueryRow(ctx, "SELECT pg_tde_is_encrypted('public.restore_probe'::regclass), pg_is_in_recovery()").Scan(&encrypted, &recovering); err != nil || !encrypted || recovering {
			t.Fatalf("encrypted promoted restore: encrypted=%v recovery=%v: %v", encrypted, recovering, err)
		}
		if ha {
			nativeRestoreSeed(t, ctx, dir, rs, rp, restored, materialize, command, start)
		}
		var wal string
		if err := restored.QueryRow(ctx, "SHOW pg_tde.wal_encrypt").Scan(&wal); err != nil || wal != "on" {
			t.Fatal("restored WAL encryption disabled", err)
		}
		// Create encrypted target metadata with the target key while source
		// credentials remain present. Correct-key reads must both succeed.
		backup(rs, rp, "stanza-create")
		backup(rs, rp, "info")
		sourceArgs := []string{"--config=" + filepath.Join(rp.root, "pgbackrest-restore.conf"), "--stanza=native", "info"}
		run(rs, rp, filepath.Join(rp.root, "pgbackrest-child"), sourceArgs...)
		for _, wrong := range []struct {
			config, entry string
		}{
			{"pgbackrest-restore.conf", "own"},
			{"pgbackrest.conf", "source"},
		} {
			bad := rs
			tde := *rs.Encryption
			bad.Encryption = &tde
			// Swap only one logical key. If the wrapper confuses source and
			// target, one of these physically encrypted metadata reads passes.
			goodKey := rs.Encryption.BackupKey
			tde.BackupKey = func(entry, purpose string) ([]byte, error) {
				if wrong.config == "pgbackrest-restore.conf" && entry == "source" || wrong.config == "pgbackrest.conf" && entry == "own" {
					entry = wrong.entry
				}
				return goodKey(entry, purpose)
			}
			cmd := command(bad, rp, filepath.Join(rp.root, "pgbackrest-child"), "--config="+filepath.Join(rp.root, wrong.config), "--stanza=native", "stanza-create")
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("wrong key read encrypted %s metadata successfully: %s", wrong.config, out)
			}
			diagnostic := strings.ToLower(string(out))
			// AES-CBC with a wrong key can pass padding validation by chance;
			// pgBackRest then rejects the decrypted metadata's invalid format.
			if !strings.Contains(diagnostic, "cryptoerror:") && !strings.Contains(diagnostic, "formaterror: key/value found outside of section") {
				t.Fatalf("wrong-key probe did not reject encrypted metadata: %v\n%s", err, out)
			}
		}
		restored.Close(ctx)
		run(rs, rp, ctl, "-D", rp.pgdata, "-m", "fast", "-w", "stop")
	}
}

// nativeRestoreS3 starts an actual local SeaweedFS object store. A TLS reverse
// proxy supplies the HTTPS endpoint required by production-rendered repositories;
// it does not emulate or intercept any S3 operations.
func nativeRestoreS3(t *testing.T, ctx context.Context, weed, dir string) pgspec.S3 {
	t.Helper()
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// Keep every reservation live until launch; closing each listener inside
	// port() lets the kernel return the same ephemeral port twice.
	var reservations []net.Listener
	defer func() {
		for _, ln := range reservations {
			_ = ln.Close()
		}
	}()
	port := func() string {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		reservations = append(reservations, ln)
		return strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	}
	s3port := port()
	args := []string{"server", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", "-dir=" + dir, "-master.telemetry=false", "-volume.max=2", "-master.volumeSizeLimitMB=128", "-volume.preStopSeconds=0", "-filer", "-s3", "-s3.port=" + s3port, "-s3.port.iceberg=0", "-s3.port.lance=0"}
	for _, flag := range []string{"master.port", "master.port.grpc", "volume.port", "volume.port.grpc", "filer.port", "filer.port.grpc", "s3.port.grpc"} {
		args = append(args, "-"+flag+"="+port())
	}
	log, err := os.Create(filepath.Join(dir, "seaweed.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd := exec.CommandContext(ctx, weed, args...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, log, log
	for _, ln := range reservations {
		if err := ln.Close(); err != nil {
			t.Fatal(err)
		}
	}
	reservations = nil
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	upstream, err := url.Parse("http://127.0.0.1:" + s3port)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewTLSServer(httputil.NewSingleHostReverseProxy(upstream))
	t.Cleanup(proxy.Close)
	endpoint, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	client := proxy.Client()
	client.Timeout = time.Second
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(30 * time.Second)
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, proxy.URL+"/native", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Do(req)
		if err == nil {
			res.Body.Close()
			if res.StatusCode == http.StatusOK || res.StatusCode == http.StatusNoContent {
				break
			}
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			body, _ := os.ReadFile(filepath.Join(dir, "seaweed.log"))
			t.Fatalf("native S3 bucket did not become ready: %v\n%s", err, body)
		}
		time.Sleep(100 * time.Millisecond)
	}
	n, err := strconv.Atoi(endpoint.Port())
	if err != nil {
		t.Fatal(err)
	}
	return pgspec.S3{Endpoint: endpoint.Hostname(), Port: n, Bucket: "native", Region: "us-east-1", PathStyle: true, VerifyTLS: false, AccessKey: "native-access", SecretKey: "native-disposable-secret"}
}
