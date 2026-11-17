// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

func TestReplicaSeedFailureSurfacesStatusAndOperationWait(t *testing.T) {
	p, rc, b := setup(t, "ha")
	s := converge(t, p, rc)
	m := s.find("demop1")
	b.statusOverrides = map[string]pgspec.StatusResponse{m.Name: {BootstrapError: "encrypted PostgreSQL bootstrap failed at replica-metadata; category=metadata-session-error; origin=local-seed-wrapper"}}
	for range 2 {
		if _, err := p.Sync(t.Context(), rc); err != nil {
			t.Fatalf("transient seed became terminal: %v", err)
		}
		if !strings.Contains(rc.SyncWait, "category=metadata-session-error") {
			t.Fatalf("operation wait omitted safe native error: %q", rc.SyncWait)
		}
		status, err := p.Status(t.Context(), rc)
		if err != nil {
			t.Fatal(err)
		}
		foundMember, foundCondition := false, false
		for _, member := range status.Members {
			if member.Name == m.Name {
				foundMember = strings.Contains(member.Agent.Message, "category=metadata-session-error") && !member.Health
			}
		}
		for _, condition := range status.Conditions {
			if condition.Type == "NativeBootstrap/"+m.Name {
				t.Fatal("duplicate native bootstrap condition family")
			}
			if condition.Type == "Bootstrap/"+m.Name {
				foundCondition = condition.Reason == "NativeBootstrapRetry" && strings.Contains(condition.Message, "category=metadata-session-error")
			}
		}
		if !foundMember || !foundCondition {
			t.Fatalf("seed diagnostic missing from member/condition: %+v", status)
		}
	}
	delete(b.statusOverrides, m.Name)
	converge(t, p, rc)
	status, err := p.Status(t.Context(), rc)
	if err != nil {
		t.Fatal(err)
	}
	for _, condition := range status.Conditions {
		if condition.Type == "Bootstrap/"+m.Name || condition.Type == "NativeBootstrap/"+m.Name {
			t.Fatal("recovery retained seed failure condition")
		}
	}
}

func TestHARestoreReplicaSeedFailureRemainsVisibleAndRetryable(t *testing.T) {
	p, rc, s := backupFixture(t, "ha")
	b := &domain.Backup{Namespace: rc.Cluster.Namespace, Cluster: rc.Cluster.Name, Name: "base", Storage: "archive", Provider: "postgres", Type: "full", Phase: domain.PhaseSucceeded, SourceVersion: rc.Cluster.Spec.Version, Postgres: &domain.PostgresBackup{Label: "20261017-021859F", Repository: "prefix/postgres/source"}}
	if err := rc.Store.CreateBackup(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	r := &domain.Restore{Namespace: rc.Cluster.Namespace, Cluster: rc.Cluster.Name, Name: "recover", Phase: domain.PhaseRunning, Source: domain.RestoreSource{Backup: "base"}}
	if err := rc.Store.CreateRestore(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	primary := s.data()[0].Name
	installBackupAgent(t, rc, func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/v1/postgres/status" {
			t.Errorf("unexpected mutation while waiting for seed: %s", req.URL.Path)
			http.NotFound(w, req)
			return
		}
		st := pgspec.StatusResponse{BootstrapError: "encrypted PostgreSQL bootstrap failed at replica-basebackup; category=basebackup-error; origin=local-seed-wrapper"}
		if strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ") == primary {
			st = pgspec.StatusResponse{Running: true, Role: "primary"}
		}
		_ = json.NewEncoder(w).Encode(st)
	})
	op := &domain.Operation{ID: "restore-seed", Kind: domain.OperationRestore, Payload: json.RawMessage(`{"restore":"recover"}`)}
	result, err := p.runRestore(t.Context(), rc, op, backupCheckpoint{Step: "ready", Member: primary})
	if err != nil || result.Done || !strings.Contains(result.Message, "category=basebackup-error") {
		t.Fatalf("restore hid seed failure or stopped retrying: %+v %v", result, err)
	}
}
