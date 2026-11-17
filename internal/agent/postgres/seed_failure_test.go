// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
)

func TestPatroniSeedFailureLatestBoundedRedacted(t *testing.T) {
	now := time.Now()
	process := agentapi.ProcessStatus{State: "running", SupervisorSession: "current", Launch: 2}
	line := func(message string) agentapi.LogLine {
		return agentapi.LogLine{Timestamp: now, Process: "patroni", Stream: "stderr", SupervisorSession: "current", Launch: 2, Message: message}
	}
	native := line(`psql: error: connection failed: FATAL: no pg_hba.conf entry password=private token=private https://user:private@store.invalid/path?signature=private`)
	marker := line("encrypted replica seed failed: metadata session")
	lines := []agentapi.LogLine{native, marker}
	got := patroniSeedFailure(lines, process, now.Add(-time.Second))
	if !strings.Contains(got, "no pg_hba.conf entry") || strings.Contains(got, "private") {
		t.Fatalf("unsafe or absent metadata diagnostic: %q", got)
	}
	lines = append(lines, line("pg_basebackup: error: replication slot invalidated password=private"), line("encrypted replica seed failed: pg_basebackup"))
	got = patroniSeedFailure(lines, process, now.Add(-time.Second))
	if !strings.Contains(got, "replication slot invalidated") || strings.Contains(got, "pg_hba") || strings.Contains(got, "private") {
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
