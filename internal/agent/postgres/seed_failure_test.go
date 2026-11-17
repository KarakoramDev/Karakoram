// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
)

func TestPatroniSeedFailureLatestAllowlisted(t *testing.T) {
	now := time.Now()
	process := agentapi.ProcessStatus{State: "running", SupervisorSession: "current", Launch: 2}
	line := func(message string) agentapi.LogLine {
		return agentapi.LogLine{Timestamp: now, Process: "patroni", Stream: "stderr", SupervisorSession: "current", Launch: 2, Message: message}
	}
	native := line(`psql: error: connection failed: FATAL: no pg_hba.conf entry password=private token=private https://user:private@store.invalid/path?signature=private`)
	marker := line("encrypted replica seed failed: metadata session")
	lines := []agentapi.LogLine{native, marker}
	got := patroniSeedFailure(lines, process, now.Add(-time.Second))
	if !strings.Contains(got, "category=metadata-session-error") || strings.Contains(got, "private") || strings.Contains(got, "pg_hba") {
		t.Fatalf("unsafe or absent metadata diagnostic: %q", got)
	}
	lines = append(lines, line("pg_basebackup: error: replication slot invalidated password=private"), line("encrypted replica seed failed: pg_basebackup"))
	got = patroniSeedFailure(lines, process, now.Add(-time.Second))
	if !strings.Contains(got, "category=basebackup-error") || strings.Contains(got, "replication slot invalidated") || strings.Contains(got, "private") {
		t.Fatalf("not latest native failure: %q", got)
	}
	process.Launch++
	if patroniSeedFailure(lines, process, now.Add(-time.Second)) != got {
		t.Fatal("retry lost latest diagnostic")
	}
	if patroniSeedFailure(lines, process, now.Add(time.Second)) != "" {
		t.Fatal("healthy/configuration cutoff retained stale failure")
	}
	process.SupervisorSession = "other"
	if patroniSeedFailure(lines, process, now.Add(-time.Second)) != "" {
		t.Fatal("different supervisor session accepted")
	}
	process.SupervisorSession = "current"
	if patroniSeedFailure([]agentapi.LogLine{native}, process, now.Add(-time.Second)) != "" {
		t.Fatal("native text alone claimed seed failure")
	}
	huge := line("psql: error: " + strings.Repeat("x", 2000) + " password=private")
	if detail := patroniSeedFailure([]agentapi.LogLine{huge, marker}, process, now.Add(-time.Second)); len(detail) > 460 || strings.Contains(detail, "private") {
		t.Fatalf("unbounded/unsafe native error: %q", detail)
	}
	if detail := patroniSeedFailure(append(lines, line(strings.Repeat("x", 33<<10))), process, now.Add(-time.Second)); detail != "" {
		t.Fatalf("scan byte bound ignored: %q", detail)
	}
	if detail := patroniSeedFailure(append(lines, make([]agentapi.LogLine, 200)...), process, now.Add(-time.Second)); detail != "" {
		t.Fatalf("scan line bound ignored: %q", detail)
	}
}

func TestPatroniSeedFailureRemovedWALIsRetryable(t *testing.T) {
	now := time.Now()
	process := agentapi.ProcessStatus{State: "running", SupervisorSession: "current", Launch: 1}
	line := agentapi.LogLine{Timestamp: now, Process: "patroni", Stream: "stderr", SupervisorSession: "current", Launch: 1, Message: "encrypted replica seed failed: required WAL removed"}
	got := patroniSeedFailure([]agentapi.LogLine{line}, process, now.Add(-time.Second))
	if !strings.Contains(got, "category=required-wal-removed") {
		t.Fatalf("removed-WAL category lost: %q", got)
	}
	message, terminal := publishBootstrapDiagnostic(bootstrapDiagnostic{Stage: "replica-wal-removed", Completed: true, State: "42883", Severity: "ERROR", MissingAPI: true})
	if message != got || terminal || strings.Contains(message, "SQLSTATE") {
		t.Fatalf("untrusted seed evidence became terminal or exposed native fields: %q, %v", message, terminal)
	}
}

func TestPatroniSeedFailureRejectsNativeSecrets(t *testing.T) {
	now := time.Now()
	process := agentapi.ProcessStatus{State: "running", SupervisorSession: "current", Launch: 1}
	line := func(text string) agentapi.LogLine {
		return agentapi.LogLine{Timestamp: now, Process: "patroni", Stream: "stderr", SupervisorSession: "current", Launch: 1, Message: text}
	}
	for _, raw := range []string{
		"FATAL: Authorization: Bearer " + strings.Repeat("a1", 32),
		"ERROR: " + strings.Repeat("Az_09-ab", 8),
		`ERROR: {"authorization":"Bearer confidential","key":"confidential"}`,
		"FATAL: X-Vault-Token: confidential",
		"ERROR: password=\n" + strings.Repeat("confidential\n", 2000),
	} {
		marker := line("encrypted replica seed failed: metadata session")
		got := patroniSeedFailure([]agentapi.LogLine{line(raw), marker}, process, now.Add(-time.Second))
		want := "encrypted PostgreSQL bootstrap failed at replica-metadata; category=metadata-session-error; origin=local-seed-wrapper"
		if got != want {
			t.Fatalf("seed published native text: %q", got)
		}
	}
}

func TestPatroniSeedFailureMissingNativeMetadata(t *testing.T) {
	now := time.Now()
	process := agentapi.ProcessStatus{State: "running", SupervisorSession: "current", Launch: 1}
	lines := []agentapi.LogLine{{Timestamp: now, Process: "patroni", Stream: "stderr", SupervisorSession: "current", Launch: 1, Message: "encrypted replica seed is missing native key metadata"}}
	got := patroniSeedFailure(lines, process, now.Add(-time.Second))
	if !strings.Contains(got, "category=native-key-metadata-missing") {
		t.Fatalf("missing native metadata hidden: %q", got)
	}
	if _, terminal := publishBootstrapDiagnostic(bootstrapDiagnostic{Stage: "replica-key-metadata", Completed: true, State: "42883", Severity: "ERROR", MissingAPI: true}); terminal {
		t.Fatal("seed evidence authorized terminal local-bootstrap failure")
	}
}

func TestEncryptedSeedOutputRemainsPrivateAndMemoryBacked(t *testing.T) {
	for _, mode := range []string{"metadata", "basebackup", "removed-wal", "success"} {
		for _, secret := range []string{"Authorization: Bearer " + strings.Repeat("a1", 32), strings.Repeat("Ab_09-xY", 8), `{"authorization":"Bearer confidential","key":"confidential"}`} {
			t.Run(mode, func(t *testing.T) {
				p := dataPaths(t.TempDir())
				s := encryptedSpec()
				s.BinDir = filepath.Join(p.root, "bin")
				if err := os.MkdirAll(s.BinDir, 0700); err != nil {
					t.Fatal(err)
				}
				write := func(name, body string) {
					t.Helper()
					if err := os.WriteFile(name, []byte(body), 0700); err != nil {
						t.Fatal(err)
					}
				}
				write(filepath.Join(s.BinDir, "psql"), `#!/bin/sh
set -eu
readlink /proc/self/fd/2 > "$KK_SEED_CAPTURE"
printf '%s\n' "$KK_PRIVATE_SEED_OUTPUT" >&2
while IFS= read -r line; do
 case "$line" in
  '\o '*) printf '%s\n' 1663_keys > "${line#* }" ;;
  '\! touch '*)
   if [ "$KK_SEED_FAIL" = metadata ]; then exit 1; fi
   touch "${line#*touch }" ;;
 esac
done
`)
				write(filepath.Join(s.BinDir, "pg_tde_basebackup"), `#!/bin/sh
set -eu
printf '%s\n' "$KK_PRIVATE_SEED_OUTPUT"
printf '%s\n' "$KK_PRIVATE_SEED_OUTPUT" >&2
if [ "$KK_SEED_FAIL" = basebackup ]; then exit 1; fi
if [ "$KK_SEED_FAIL" = removed-wal ]; then
 printf '%s\n' 'pg_basebackup: error: backup failed: ERROR: requested WAL segment 000000010000000000000001 has already been removed'
 exit 1
fi
mkdir pg_tde
printf '%s\n' native > pg_tde/1663_keys
printf '%s\n' 'write-ahead log start point: 0/1000028' 'write-ahead log end point: 0/1000100' 'base backup completed'
`)
				wrapper := filepath.Join(p.root, "seed")
				write(wrapper, encryptionToolScript(s, p, "pg_tde_basebackup"))
				capture := filepath.Join(p.root, "capture")
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, wrapper, "--pgdata="+p.pgdata, "--dbname=host=synthetic user=replication")
				cmd.Env = append(os.Environ(), "KK_PRIVATE_SEED_OUTPUT="+secret, "KK_SEED_FAIL="+mode, "KK_SEED_CAPTURE="+capture, "TMPDIR="+p.root)
				out, err := cmd.CombinedOutput()
				if (err == nil) != (mode == "success") {
					t.Fatalf("seed outcome: %s: %v", out, err)
				}
				marker := "encrypted replica seed verified WAL method: fetch"
				if mode == "metadata" {
					marker = "encrypted replica seed failed: metadata session"
				}
				if mode == "basebackup" {
					marker = "encrypted replica seed failed: pg_basebackup"
				}
				if mode == "removed-wal" {
					marker = "encrypted replica seed failed: required WAL removed"
				}
				if strings.TrimSpace(string(out)) != marker {
					t.Fatalf("seed exposed native output: %q", out)
				}
				logPath, err := os.ReadFile(capture)
				if err != nil {
					t.Fatal(err)
				}
				name := strings.TrimSpace(string(logPath))
				if !strings.HasPrefix(name, "/dev/shm/karakoram-seed.") {
					t.Fatalf("raw output was not memory-backed: %q", name)
				}
				if _, err := os.Stat(filepath.Dir(name)); !os.IsNotExist(err) {
					t.Fatalf("raw output survived seed completion: %v", err)
				}
			})
		}
	}
}
