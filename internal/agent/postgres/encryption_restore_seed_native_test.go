// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"github.com/jackc/pgx/v5"
)

func nativeRestorePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}

// Use a real disposable KV-v2 server, behind TLS, for native pg_tde key access.
func nativeRestoreVault(t *testing.T, ctx context.Context, dir string) (string, []byte, string) {
	t.Helper()
	bin := os.Getenv("KARAKORAM_TEST_OPENBAO_BIN")
	if bin == "" {
		bin = os.Getenv("KARAKORAM_TEST_VAULT_BIN")
	}
	if bin == "" {
		t.Skip("KARAKORAM_TEST_OPENBAO_BIN or KARAKORAM_TEST_VAULT_BIN required for native HA restore")
	}
	address := fmt.Sprintf("127.0.0.1:%d", nativeRestorePort(t))
	access := "disposable-native-restore-root"
	log, err := os.Create(filepath.Join(dir, "kms.log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, bin, "server", "-dev", "-dev-no-store-token", "-dev-listen-address="+address, "-dev-root-token-id="+access)
	cmd.Env = append(os.Environ(), "HOME="+dir)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait(); log.Close() })
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(20 * time.Second)
	for {
		req, err := http.NewRequestWithContext(ctx, "POST", "http://"+address+"/v1/sys/mounts/karakoram", strings.NewReader(`{"type":"kv","options":{"version":"2"}}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Vault-Token", access)
		res, err := client.Do(req)
		if err == nil {
			res.Body.Close()
			if res.StatusCode == http.StatusNoContent || res.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("native KV server did not start: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	upstream, err := url.Parse("http://" + address)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewTLSServer(httputil.NewSingleHostReverseProxy(upstream))
	t.Cleanup(proxy.Close)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: proxy.Certificate().Raw})
	return proxy.URL, ca, access
}

func nativeRestoreSeed(t *testing.T, ctx context.Context, dir string, s pgspec.Spec, p paths, primary *pgx.Conn,
	materialize func(pgspec.Spec, paths), command func(pgspec.Spec, paths, string, ...string) *exec.Cmd, start func(pgspec.Spec, paths) *pgx.Conn) {
	t.Helper()
	// Direct pg_ctl lacks Patroni's post-bootstrap _sanitize_auto_conf step.
	// Without it a copied recovery_target=immediate promotes the new standby.
	// Clear only the completed restore's one-shot settings, not its HBA fence.
	rows, err := primary.Query(ctx, "SELECT DISTINCT name FROM pg_file_settings WHERE sourcefile=$1 AND (name LIKE 'recovery_target%' OR name='restore_command')", filepath.Join(p.pgdata, "postgresql.auto.conf"))
	if err != nil {
		t.Fatal(err)
	}
	settings, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range settings {
		if _, err := primary.Exec(ctx, "ALTER SYSTEM RESET "+pgx.Identifier{name}.Sanitize()); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("Patroni-equivalent promoted-primary recovery sanitation: %v", settings)
	write := func(path, body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	// Exercise seeding while the restore descriptor keeps clients fenced.
	// Unit tests separately cover the descriptor-cleared recovery hold.
	s.Postgres.RecoveryClientsHeld = true
	fixed := strings.Join(hba(s), "\n") + "\n"
	if strings.Contains(fixed, " all all 127.0.0.1/32 ") {
		t.Fatal("restore client fence is open")
	}
	metadata := "hostssl postgres " + s.Replication.Username + " 127.0.0.1/32 scram-sha-256 clientcert=verify-ca"
	old := strings.ReplaceAll(fixed, metadata, "hostssl postgres "+s.Replication.Username+" replica.invalid scram-sha-256")
	if old == fixed {
		t.Fatal("rendered metadata CIDR rule missing")
	}
	rp := dataPaths(filepath.Join(dir, "replica"))
	rs := s
	postgres := *s.Postgres
	rs.Postgres = &postgres
	rs.Bootstrap, rs.Backup = nil, nil
	rs.Postgres.Parameters = map[string]string{"port": fmt.Sprint(nativeRestorePort(t)), "archive_mode": "off"}
	tde := *s.Encryption
	rs.Encryption = &tde
	tde.CAFile, tde.TokenFile = filepath.Join(rp.root, "broker-ca.pem"), filepath.Join(rp.root, "broker-access")
	materialize(rs, rp)
	dsn := "host=localhost hostaddr=127.0.0.1 port=" + s.Postgres.Parameters["port"] + " sslmode=verify-full sslrootcert=" + filepath.Join(p.root, "ca.pem") + " user=" + s.Replication.Username + " password=" + s.Replication.Password
	seed := func() ([]byte, error) {
		return command(rs, rp, filepath.Join(rp.root, "pg_tde_basebackup"), "--pgdata="+rp.pgdata, "-X", "stream", "--checkpoint=fast", "-R", "--dbname="+dsn).CombinedOutput()
	}
	reload := func(body string) {
		t.Helper()
		write(filepath.Join(p.root, "pg_hba.conf"), body)
		if _, err := primary.Exec(ctx, "SELECT pg_reload_conf()"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Logf("old restore-fenced pg_hba control:\n%s", old)
	reload(old)
	out, err := seed()
	if err == nil || !strings.Contains(string(out), "encrypted replica seed failed: metadata session") || strings.Contains(string(out), "no pg_hba.conf entry") {
		t.Fatalf("old hostname rule did not reject native seed: %v\n%s", err, out)
	}
	t.Log("FAIL-before control: old hostname pg_hba rejected real seed; only the fixed metadata-session failure marker is published")
	now := time.Now()
	var lines []agentapi.LogLine
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		lines = append(lines, agentapi.LogLine{Timestamp: now, Process: "patroni", Stream: "stderr", SupervisorSession: "native", Launch: 1, Message: line})
	}
	detail := patroniSeedFailure(lines, agentapi.ProcessStatus{State: "running", SupervisorSession: "native", Launch: 1}, now.Add(-time.Second))
	if !strings.Contains(detail, "category=metadata-session-error") {
		t.Fatalf("native seed error not surfaced: %q", detail)
	}
	t.Logf("new restore-fenced pg_hba:\n%s", fixed)
	reload(fixed)
	out, err = command(rs, rp, filepath.Join(rs.BinDir, "psql"), "-X", "--dbname="+dsn+" dbname=postgres replication=false sslcert='' sslkey=''", "-c", "SELECT 1").CombinedOutput()
	if err == nil || !strings.Contains(strings.ToLower(string(out)), "client certificate") {
		t.Fatalf("fenced metadata admission did not reject a password-only client: %v\n%s", err, out)
	}
	t.Log("PASS: fenced metadata admission rejects a password-only client without a member certificate")
	out, err = seed()
	if err != nil {
		t.Fatalf("CIDR-fenced native seed: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "encrypted replica seed verified WAL method: fetch") {
		t.Fatalf("missing native WAL evidence: %s", out)
	}
	replica := start(rs, rp)
	if _, err := primary.Exec(ctx, "INSERT INTO public.restore_probe VALUES (4,'native_ha_streaming_marker')"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		var restored, live int
		var streaming, recovering bool
		err := replica.QueryRow(ctx, "SELECT (SELECT count(*) FROM public.restore_probe WHERE marker='native_backup_boundary'), (SELECT count(*) FROM public.restore_probe WHERE marker='native_ha_streaming_marker'), EXISTS (SELECT FROM pg_stat_wal_receiver WHERE status='streaming'), pg_is_in_recovery()").Scan(&restored, &live, &streaming, &recovering)
		if err == nil && restored == 1 && live == 1 && streaming && recovering {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("replica did not stream restored and new rows: restored=%d live=%d streaming=%v recovery=%v err=%v", restored, live, streaming, recovering, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Log("PASS: rendered restore-fenced CIDR admission seeds encrypted replica; restored marker and subsequent streaming marker readable")
}
