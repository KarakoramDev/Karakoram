// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

func TestPatroniBootstrapDiagnosticRequiresReapedNativeEvidence(t *testing.T) {
	now := time.Now()
	exit := 1
	process := agentapi.ProcessStatus{State: "failed", SupervisorSession: "session", Launch: 2}
	fatal := agentapi.LogLine{Timestamp: now, Process: "patroni", Stream: "stderr", SupervisorSession: "session", Launch: 2, ExitCode: &exit, Message: "patroni.exceptions.PatroniFatalException: Failed to bootstrap cluster"}
	for _, tc := range []struct {
		name   string
		change func(*agentapi.LogLine, *agentapi.ProcessStatus)
		want   bool
	}{
		{"fatal exit", func(*agentapi.LogLine, *agentapi.ProcessStatus) {}, true},
		{"retry running retains diagnostic", func(_ *agentapi.LogLine, p *agentapi.ProcessStatus) { p.Launch++; p.State = "running" }, true},
		{"not reaped", func(l *agentapi.LogLine, _ *agentapi.ProcessStatus) { l.ExitCode = nil }, false},
		{"current running", func(_ *agentapi.LogLine, p *agentapi.ProcessStatus) { p.State = "running" }, false},
		{"clean exit", func(l *agentapi.LogLine, _ *agentapi.ProcessStatus) { zero := 0; l.ExitCode = &zero }, false},
		{"old session", func(l *agentapi.LogLine, _ *agentapi.ProcessStatus) { l.SupervisorSession = "old" }, false},
		{"old configuration", func(l *agentapi.LogLine, _ *agentapi.ProcessStatus) { l.Timestamp = now.Add(-time.Hour) }, false},
		{"future launch", func(l *agentapi.LogLine, _ *agentapi.ProcessStatus) { l.Launch++ }, false},
		{"starting", func(l *agentapi.LogLine, _ *agentapi.ProcessStatus) { l.Message = "waiting for leader to bootstrap" }, false},
		{"recovering", func(l *agentapi.LogLine, _ *agentapi.ProcessStatus) { l.Message = "database system is starting up" }, false},
		{"renamed directory", func(l *agentapi.LogLine, _ *agentapi.ProcessStatus) {
			l.Message = "renaming data directory to postgres.failed"
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			line, p := fatal, process
			tc.change(&line, &p)
			got := patroniBootstrapFailure([]agentapi.LogLine{line}, p, now.Add(-time.Second))
			if (got != "") != tc.want {
				t.Fatalf("diagnostic=%q want failure=%v", got, tc.want)
			}
		})
	}
}

func TestPatroniBootstrapFailureBoundsAndRedactsNativeError(t *testing.T) {
	now := time.Now()
	exit := 1
	process := agentapi.ProcessStatus{State: "failed", SupervisorSession: "session", Launch: 2}
	line := agentapi.LogLine{Timestamp: now, Process: "patroni", Stream: "stderr", SupervisorSession: "session", Launch: 2, ExitCode: &exit}
	native, fatal := line, line
	native.Stream = "stdout"
	native.Message = "P00 ERROR: [032]: option 'repo' invalid password=private https://private.invalid/?signature=private"
	fatal.Message = "patroni.exceptions.PatroniFatalException: Failed to bootstrap cluster secret=private"
	got := patroniBootstrapFailure([]agentapi.LogLine{native, fatal}, process, now.Add(-time.Second))
	if !strings.Contains(got, "pgBackRest error [032]") || strings.Contains(got, "private") || len(got) > 180 {
		t.Fatalf("unsafe or missing native diagnostic: %q", got)
	}
	retry := process
	retry.Launch++
	retry.State = "running"
	if message := patroniBootstrapFailure([]agentapi.LogLine{native, fatal}, retry, now.Add(-time.Second)); message != got {
		t.Fatalf("new launch must retain latest diagnostic: %q", message)
	}
	if message := patroniBootstrapFailure([]agentapi.LogLine{native, fatal}, retry, now.Add(time.Second)); message != "" {
		t.Fatalf("healthy/configuration cutoff retained stale failure: %q", message)
	}
	transient := native
	transient.Message = "P00 ERROR: [082]: archive timeout password=private"
	if message := patroniBootstrapFailure([]agentapi.LogLine{transient, fatal}, process, now.Add(-time.Second)); !strings.Contains(message, "[082]") {
		t.Fatalf("transient native diagnostic vanished: %q", message)
	}
	wrong := native
	wrong.Launch = 1
	if got := patroniBootstrapFailure([]agentapi.LogLine{wrong, fatal}, process, now.Add(-time.Second)); strings.Contains(got, "[032]") {
		t.Fatalf("attached another launch's native error: %q", got)
	}
	oversize := line
	oversize.Message = strings.Repeat("x", 32<<10)
	if got := patroniBootstrapFailure([]agentapi.LogLine{fatal, oversize}, process, now.Add(-time.Second)); got != "" {
		t.Fatalf("exceeded byte scan bound: %q", got)
	}
	lines := append([]agentapi.LogLine{fatal}, make([]agentapi.LogLine, 200)...)
	if got := patroniBootstrapFailure(lines, process, now.Add(-time.Second)); got != "" {
		t.Fatalf("exceeded line scan bound: %q", got)
	}
}

func TestBootstrapRestoreTerminalFailureRequiresCurrentTrustedReceipt(t *testing.T) {
	now := time.Now()
	started := now.Add(-time.Second)
	exit := 1
	process := agentapi.ProcessStatus{State: "failed", SupervisorSession: "session", Launch: 2, StartedAt: &started, ExitCode: &exit}
	for _, tc := range []struct {
		name    string
		receipt string
		change  func(*agentapi.ProcessStatus)
		stale   bool
		want    bool
	}{
		{"invalid option", `{"exitCode":32}`, nil, false, true},
		{"transient native error", `{"exitCode":82}`, nil, false, false},
		{"generic bootstrap failure", `{"exitCode":1}`, nil, false, false},
		{"spoofed log payload", `{"message":"ERROR: [032]: patroni.exceptions.PatroniFatalException: Failed to bootstrap cluster"}`, nil, false, false},
		{"malformed receipt", `{"exitCode":32`, nil, false, false},
		{"oversized receipt", strings.Repeat("x", 129), nil, false, false},
		{"old attempt", `{"exitCode":32}`, nil, true, false},
		{"new launch", `{"exitCode":32}`, func(p *agentapi.ProcessStatus) { p.Launch++; next := now.Add(time.Second); p.StartedAt = &next }, false, false},
		{"running retry", `{"exitCode":32}`, func(p *agentapi.ProcessStatus) { p.Launch++; p.State = "running" }, false, false},
		{"missing launch timestamp", `{"exitCode":32}`, func(p *agentapi.ProcessStatus) { p.StartedAt = nil }, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := dataPaths(t.TempDir())
			if err := os.MkdirAll(p.root, 0700); err != nil {
				t.Fatal(err)
			}
			name := filepath.Join(p.root, "bootstrap-restore-error.json")
			if err := os.WriteFile(name, []byte(tc.receipt), 0600); err != nil {
				t.Fatal(err)
			}
			stamp := now
			if tc.stale {
				stamp = now.Add(-time.Hour)
			}
			if err := os.Chtimes(name, stamp, stamp); err != nil {
				t.Fatal(err)
			}
			state := process
			if tc.change != nil {
				tc.change(&state)
			}
			if got := bootstrapRestoreFailed(p, state, started); got != tc.want {
				t.Fatalf("terminal=%v want=%v", got, tc.want)
			}
			if bootstrapRestoreFailed(p, state, now.Add(time.Second)) {
				t.Fatal("old configuration receipt remained terminal")
			}
		})
	}
}

func TestBootstrapLogsCannotAuthorizeTerminalFailure(t *testing.T) {
	now := time.Now()
	started := now.Add(-time.Second)
	exit := 1
	process := agentapi.ProcessStatus{State: "failed", SupervisorSession: "session", Launch: 2, StartedAt: &started, ExitCode: &exit}
	line := agentapi.LogLine{Timestamp: now, Process: "patroni", Stream: "stderr", SupervisorSession: "session", Launch: 2, ExitCode: &exit}
	native, fatal := line, line
	native.Message = "upstream response: P00 ERROR: [032]: password=private"
	fatal.Message = "upstream response: patroni.exceptions.PatroniFatalException: Failed to bootstrap cluster"
	if message := patroniBootstrapFailure([]agentapi.LogLine{native, fatal}, process, started); message == "" || strings.Contains(message, "private") {
		t.Fatalf("expected only a safe retry diagnostic: %q", message)
	}
	if bootstrapRestoreFailed(dataPaths(t.TempDir()), process, started) {
		t.Fatal("spoofable native logs authorized terminal failure without a trusted receipt")
	}
}

func TestRenderedBootstrapRestorePreservesNativeExitAndClearsFailureOnSuccess(t *testing.T) {
	p := dataPaths(t.TempDir())
	if err := os.MkdirAll(p.root, 0700); err != nil {
		t.Fatal(err)
	}
	s := testSpec()
	s.Bootstrap = &pgspec.Bootstrap{Method: "restore", Generation: 7, Restore: &pgspec.Restore{Source: pgspec.Repository{Stanza: "kk"}}}
	files, err := render(s, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	var script string
	for _, file := range files {
		if file.name == "bootstrap-restore.sh" {
			script = file.content
		}
	}
	if strings.Count(script, "/usr/bin/pgbackrest") != 1 {
		t.Fatal("rendered restore must contain exactly one native executable")
	}
	fixture := filepath.Join(p.root, "pgbackrest-fixture")
	script = strings.Replace(script, "/usr/bin/pgbackrest", shellQuote(fixture), 1)
	scriptPath := filepath.Join(p.root, "bootstrap-restore.sh")
	if err := os.WriteFile(scriptPath, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	receipt := filepath.Join(p.root, "bootstrap-restore-error.json")
	marker := filepath.Join(p.root, "bootstrap-generation.json")
	for _, name := range []string{receipt, receipt + ".tmp"} {
		if err := os.WriteFile(name, []byte("stale receipt"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	// Only relocate the native executable. Execute the production shell, native
	// exit-status handling, atomic receipt publication and completion receipt.
	writeFixture := func(code string) {
		t.Helper()
		body := "#!/bin/sh\n[ ! -e " + shellQuote(receipt) + " ] || exit 99\n[ ! -e " + shellQuote(receipt+".tmp") + " ] || exit 99\nexit " + code + "\n"
		if err := os.WriteFile(fixture, []byte(body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	writeFixture("32")
	output, err := exec.CommandContext(t.Context(), "/bin/sh", scriptPath).CombinedOutput()
	var nativeExit *exec.ExitError
	if !errors.As(err, &nativeExit) || nativeExit.ExitCode() != 32 {
		t.Fatalf("rendered restore masked native exit: err=%v output=%q", err, output)
	}
	data, err := os.ReadFile(receipt)
	if err != nil || string(data) != "{\"exitCode\":32}\n" {
		t.Fatalf("wrong native failure receipt: %q %v", data, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("failed restore published completion: %v", err)
	}
	writeFixture("0")
	if output, err := exec.CommandContext(t.Context(), "/bin/sh", scriptPath).CombinedOutput(); err != nil {
		t.Fatalf("successful native retry failed: %v output=%q", err, output)
	}
	for _, name := range []string{receipt, receipt + ".tmp"} {
		if _, err := os.Stat(name); !os.IsNotExist(err) {
			t.Fatalf("successful retry retained failure receipt %s: %v", filepath.Base(name), err)
		}
	}
	data, err = os.ReadFile(marker)
	if err != nil || string(data) != "7\n" {
		t.Fatalf("successful retry omitted completion generation: %q %v", data, err)
	}
}
