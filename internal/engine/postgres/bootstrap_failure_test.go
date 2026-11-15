// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

func TestRestoreBootstrapFailureIsTerminalWhileStartingStillWaits(t *testing.T) {
	for _, step := range []string{"primary", "clone-primary", "ready"} {
		for _, terminal := range []bool{false, true} {
			name := step + "/starting"
			if terminal {
				name = step + "/failed"
			}
			t.Run(name, func(t *testing.T) {
				p, rc, s := backupFixture(t, "single")
				if step == "clone-primary" {
					rc.Cluster.Spec.DataSource = &domain.DataSource{Cluster: "demo", Backup: "base"}
				}
				b := &domain.Backup{Namespace: "default", Cluster: "demo", Name: "base", Storage: "archive", Provider: "postgres", Type: "full", Phase: domain.PhaseSucceeded, SourceVersion: rc.Cluster.Spec.Version, Postgres: &domain.PostgresBackup{Label: "20261017-021859F", Repository: "prefix/postgres/default/demo-incarnation"}}
				if err := rc.Store.CreateBackup(t.Context(), b); err != nil {
					t.Fatal(err)
				}
				r := &domain.Restore{Namespace: "default", Cluster: "demo", Name: "initial-restore", Phase: domain.PhaseRunning, Source: domain.RestoreSource{Backup: "base"}}
				if err := rc.Store.CreateRestore(t.Context(), r); err != nil {
					t.Fatal(err)
				}
				installBackupAgent(t, rc, func(w http.ResponseWriter, req *http.Request) {
					if req.URL.Path != "/v1/postgres/status" {
						t.Errorf("unexpected mutation while observing failed bootstrap: %s", req.URL.Path)
						http.NotFound(w, req)
						return
					}
					st := pgspec.StatusResponse{Role: "starting"}
					st.BootstrapError = "PatroniFatalException: Failed to bootstrap cluster; pgBackRest error [082] password=private"
					if terminal {
						st.BootstrapError = "PatroniFatalException: Failed to bootstrap cluster; pgBackRest error [032] password=private"
						st.BootstrapFailed = true
					}
					_ = json.NewEncoder(w).Encode(st)
				})
				op := &domain.Operation{ID: "native-restore", Kind: domain.OperationRestore, Payload: json.RawMessage(`{"restore":"initial-restore"}`)}
				cp := backupCheckpoint{Step: step, Member: s.data()[0].Name}
				result, err := p.runRestore(t.Context(), rc, op, cp)
				if terminal {
					if !errors.Is(err, engine.ErrInvalid) || !strings.Contains(err.Error(), "pgBackRest error [032]") || strings.Contains(err.Error(), "private") {
						t.Fatalf("terminal restore remained pending or leaked diagnostic: %v", err)
					}
				} else if err != nil || result.Done {
					t.Fatalf("transient startup failed restore: %+v %v", result, err)
				}
				if !terminal && (!strings.Contains(result.Message, "pgBackRest error [082]") || strings.Contains(result.Message, "private")) {
					t.Fatalf("retry did not expose a safe native diagnostic: %+v", result)
				}
			})
		}
	}
}

func TestCitusRestoreSeedBootstrapFailureIsTerminal(t *testing.T) {
	for _, clone := range []bool{false, true} {
		for _, seed := range []string{"demop0", "worker1"} {
			for _, terminal := range []bool{false, true} {
				name := seed + "/starting"
				if terminal {
					name = seed + "/failed"
				}
				if clone {
					name += "/clone"
				}
				t.Run(name, func(t *testing.T) {
					p, rc, s := citusOpsFixture(t)
					b := &domain.Backup{Namespace: rc.Cluster.Namespace, Cluster: rc.Cluster.Name, Name: "base", Provider: "postgres", Storage: "archive", Type: "full", SourceVersion: rc.Cluster.Spec.Version, SourceTopology: rc.Cluster.Spec.Topology, Phase: domain.PhaseSucceeded, Postgres: &domain.PostgresBackup{Label: "coordinator", Repository: "source/g0", RestorePoint: "marker", Groups: []domain.PostgresBackupGroup{{Group: 0, Backup: domain.PostgresBackup{Label: "coordinator", Repository: "source/g0"}, LSN: "0/100"}, {Group: 1, Backup: domain.PostgresBackup{Label: "worker", Repository: "source/g1"}, LSN: "0/200"}}}}
					if err := rc.Store.CreateBackup(t.Context(), b); err != nil {
						t.Fatal(err)
					}
					r := &domain.Restore{Namespace: rc.Cluster.Namespace, Cluster: rc.Cluster.Name, Name: "recover", Source: domain.RestoreSource{Backup: b.Name}, Phase: domain.PhaseRunning}
					installBackupAgent(t, rc, func(w http.ResponseWriter, req *http.Request) {
						if req.URL.Path != "/v1/postgres/status" {
							t.Errorf("failed seed observation initiated a mutation: %s", req.URL.Path)
							http.NotFound(w, req)
							return
						}
						st := pgspec.StatusResponse{Role: "starting"}
						st.BootstrapError = "PatroniFatalException: Failed to bootstrap cluster; pgBackRest error [082] password=private"
						if terminal {
							st.BootstrapError = "PatroniFatalException: Failed to bootstrap cluster; pgBackRest error [032] password=private"
							st.BootstrapFailed = true
						}
						_ = json.NewEncoder(w).Encode(st)
					})
					cp := backupCheckpoint{Step: "citus-primaries", CitusRestore: &citusRestoreCheckpoint{Seeds: []string{seed}, Clone: clone}}
					op := &domain.Operation{ID: "distributed-restore", Kind: domain.OperationRestore}
					result, err := p.runCitusRestore(t.Context(), rc, op, cp, s, r)
					if terminal {
						if !errors.Is(err, engine.ErrInvalid) || !strings.Contains(err.Error(), seed) || !strings.Contains(err.Error(), "pgBackRest error [032]") || strings.Contains(err.Error(), "private") {
							t.Fatalf("terminal seed remained pending or leaked diagnostic: %v", err)
						}
					} else if err != nil || result.Done || result.Step != cp.Step {
						t.Fatalf("transient seed failed or advanced restore: %+v %v", result, err)
					}
					if !terminal && (!strings.Contains(result.Message, "pgBackRest error [082]") || strings.Contains(result.Message, "private")) {
						t.Fatalf("distributed retry omitted safe native diagnostic: %+v", result)
					}
				})
			}
		}
	}
}

func TestDistributedPrimaryPreservesBootstrapFailureWithoutHidingHealthyLeader(t *testing.T) {
	_, rc, s := citusOpsFixture(t)
	seed := s.data()[0]
	replica := *seed
	replica.Name = "coordinator-replica"
	s.Members = append(s.Members, &replica)
	healthy := false
	installBackupAgent(t, rc, func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/v1/postgres/status" {
			http.NotFound(w, req)
			return
		}
		name := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
		st := pgspec.StatusResponse{Role: "starting"}
		if name == seed.Name || name == "worker1" {
			st.BootstrapError = "PatroniFatalException: Failed to bootstrap cluster; pgBackRest error [032]"
			st.BootstrapFailed = true
		}
		if healthy && name == replica.Name {
			st = pgspec.StatusResponse{Running: true, Role: "primary", Leader: name}
		}
		_ = json.NewEncoder(w).Encode(st)
	})
	for _, group := range s.groups() {
		m, st, err := group.primary(t.Context(), rc)
		if m != nil || st.BootstrapError == "" || !errors.Is(err, engine.ErrInvalid) {
			t.Fatalf("group %d swallowed terminal bootstrap: member=%v status=%+v err=%v", group.id, m, st, err)
		}
	}
	if _, st, err := primary(t.Context(), rc, s); st.BootstrapError == "" || !errors.Is(err, engine.ErrInvalid) {
		t.Fatalf("distributed primary discarded coordinator failure: %+v %v", st, err)
	}
	healthy = true
	m, st, err := s.group(0).primary(t.Context(), rc)
	if err != nil || m == nil || m.Name != replica.Name || !st.Running {
		t.Fatalf("failed follower hid a healthy group leader: member=%v status=%+v err=%v", m, st, err)
	}
}
