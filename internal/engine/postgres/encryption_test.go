// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

func TestEncryptionVersionsAndTopologies(t *testing.T) {
	p := New(Options{})
	for _, version := range []string{"16.15.1", "17.11.1", "18.6.1"} {
		for _, topology := range []string{"single", "ha", "distributed"} {
			spec := domain.ClusterSpec{Version: version, Topology: domain.Topology{Type: topology}, Encryption: &domain.EncryptionSpec{}}
			err := p.ValidateEncryption(spec)
			if strings.HasPrefix(version, "16.") {
				var field *engine.ValidationError
				if !errors.As(err, &field) || field.Field != "spec.encryption" || !strings.Contains(err.Error(), version) {
					t.Fatalf("missing version/field rejection: %v", err)
				}
				err = p.Validate(t.Context(), nil, &domain.Cluster{Name: "demo", Spec: spec})
				if !errors.As(err, &field) || field.Field != "spec.encryption" {
					t.Fatalf("ordinary validation lost the encryption field: %v", err)
				}
			} else if err != nil {
				t.Fatalf("%s/%s: %v", version, topology, err)
			}
		}
	}
	if err := p.ValidateEncryption(domain.ClusterSpec{Version: "16.15.1"}); err != nil {
		t.Fatal("unencrypted PG16 changed", err)
	}
}

func TestEncryptionMajorUpgradeGate(t *testing.T) {
	p, rc, _ := setup(t, "single")
	old := *rc.Cluster
	old.Spec.Encryption = &domain.EncryptionSpec{}
	next := old
	next.Spec.Version = "18.6.1"
	err := p.Validate(t.Context(), &old, &next)
	var field *engine.ValidationError
	const message = "major-version upgrade of encrypted clusters is not supported in this release; restore a logical copy into a new encrypted cluster"
	if !errors.As(err, &field) || field.Field != "spec.version" || field.Message != message {
		t.Fatalf("missing encrypted major-upgrade gate: %v", err)
	}
	// The existing unencrypted adjacent-major validation is unchanged.
	old.Spec.Encryption, next.Spec.Encryption = nil, nil
	if err := p.Validate(t.Context(), &old, &next); err != nil {
		t.Fatal("unencrypted major upgrade changed", err)
	}
	// Encrypted same-major updates remain supported.
	old.Spec.Version, next.Spec.Version = "17.10.1", "17.11.1"
	old.Spec.Encryption, next.Spec.Encryption = &domain.EncryptionSpec{}, &domain.EncryptionSpec{}
	if err := p.Validate(t.Context(), &old, &next); err != nil {
		t.Fatal("encrypted minor upgrade changed", err)
	}
}

type postgresEncryptionSource struct{}

func (postgresEncryptionSource) MemberEncryption(context.Context, *domain.Cluster) (*agentapi.EncryptionConfig, error) {
	return &agentapi.EncryptionConfig{Active: "entry-1"}, nil
}

func TestEncryptedMemberConfigurationAndPackages(t *testing.T) {
	for _, topology := range []string{"single", "ha"} {
		t.Run(topology, func(t *testing.T) {
			p, rc, _ := setup(t, topology)
			s := converge(t, p, rc)
			rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
			rc.Encryption = postgresEncryptionSource{}
			for _, member := range s.Members {
				cfg, err := p.MemberConfig(t.Context(), rc, member.Name)
				if err != nil {
					t.Fatal(err)
				}
				if member.Role != "data" {
					if cfg.Encryption != nil {
						t.Fatalf("proxy %s received database encryption", member.Name)
					}
					continue
				}
				if cfg.Encryption == nil || cfg.Encryption.Active != "entry-1" {
					t.Fatalf("member %s omitted encryption", member.Name)
				}
				runtime, err := p.runtimeSpec(rc, member)
				if err != nil {
					t.Fatal(err)
				}
				prepare := strings.Join(runtime.Prepare, "\n")
				if !strings.Contains(prepare, "percona-pgbackrest='1:2.60.0-1+4.7.noble'") || strings.Contains(prepare, "percona-pgbackrest='1:2.59.1-1.noble'") {
					t.Fatal("encrypted member would install an unsafe pgBackRest version")
				}
			}
			rc.Encryption = nil
			for _, member := range s.Members {
				cfg, err := p.MemberConfig(t.Context(), rc, member.Name)
				if member.Role == "data" {
					if !errors.Is(err, engine.ErrUnavailable) {
						t.Fatalf("data member %s accepted without encryption source: %v", member.Name, err)
					}
				} else if err != nil || cfg.Encryption != nil {
					t.Fatalf("proxy %s depends on encryption source: %+v %v", member.Name, cfg.Encryption, err)
				}
			}
			rc.Cluster.Spec.Encryption = nil
			runtime, err := p.runtimeSpec(rc, s.data()[0])
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(strings.Join(runtime.Prepare, "\n"), "percona-pgbackrest='1:2.59.1-1.noble'") {
				t.Fatal("unencrypted package pin changed")
			}
		})
	}
}

func TestPostgres18EncryptionPackagesDoNotChangePlainPreparation(t *testing.T) {
	p, rc, _ := setup(t, "single")
	s := converge(t, p, rc)
	rc.Cluster.Spec.Version = "18.6.1"
	member := s.data()[0]
	baseline, err := p.runtimeSpec(rc, member)
	if err != nil {
		t.Fatal(err)
	}
	plain := strings.Join(baseline.Prepare, "\n")
	if strings.Contains(plain, "percona-pg-tde") || !strings.Contains(plain, "percona-postgresql-18='3:18.6-1.noble'") {
		t.Fatalf("plain PostgreSQL 18 preparation changed: %s", plain)
	}
	rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
	encrypted, err := p.runtimeSpec(rc, member)
	if err != nil {
		t.Fatal(err)
	}
	for _, pin := range []string{"percona-pg-tde18='1:2.2.2-1.noble'", "percona-pg-tde18-client='1:2.2.2-1.noble'"} {
		if !strings.Contains(strings.Join(encrypted.Prepare, "\n"), pin) {
			t.Fatalf("missing qualified encryption package %s", pin)
		}
	}
	rc.Cluster.Spec.Encryption = nil
	after, err := p.runtimeSpec(rc, member)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(after.Prepare, "\n"); got != plain {
		t.Fatal("encryption changed subsequent plain preparation bytes")
	}
}

func TestRestoreEncryptionBoundaryAndProvenance(t *testing.T) {
	for _, sourceEncrypted := range []bool{false, true} {
		for _, targetEncrypted := range []bool{false, true} {
			p, rc, _ := backupFixture(t, "single")
			if targetEncrypted {
				rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
			}
			backup := &domain.Backup{
				Namespace: "default", Cluster: "source", Name: "base",
				Provider: "postgres", Storage: "archive", Phase: domain.PhaseSucceeded,
				SourceVersion: rc.Cluster.Spec.Version,
				Postgres:      &domain.PostgresBackup{Label: "20261017-021859F", Repository: "prefix/source"},
			}
			if sourceEncrypted {
				backup.EncryptionEntry = "source-entry"
			}
			if err := rc.Store.CreateBackup(t.Context(), backup); err != nil {
				t.Fatal(err)
			}
			_, restore, err := p.resolveRestore(t.Context(), rc, restoreSource{Namespace: "default", Cluster: "source", Backup: "base"})
			if sourceEncrypted != targetEncrypted {
				var field *engine.ValidationError
				if !errors.As(err, &field) || field.Field != "spec.encryption" || !strings.Contains(err.Error(), "pg_dump/pg_restore") {
					t.Fatalf("missing logical migration rejection: %v", err)
				}
			} else if err != nil || restore.Source.EncryptionEntry != backup.EncryptionEntry {
				t.Fatalf("source repository key provenance changed: %+v %v", restore.Source, err)
			}
		}
	}
}

func TestEncryptedDistributedMemberConfigurations(t *testing.T) {
	p, rc, _, _ := setupDistributed(t, 1)
	s := converge(t, p, rc)
	rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
	rc.Encryption = postgresEncryptionSource{}
	groups := map[int]bool{}
	for _, member := range s.Members {
		cfg, err := p.MemberConfig(t.Context(), rc, member.Name)
		if err != nil {
			t.Fatal(err)
		}
		if member.Role != "data" {
			if cfg.Encryption != nil {
				t.Fatalf("distributed proxy %s received database keys", member.Name)
			}
			continue
		}
		groups[member.Group] = true
		if cfg.Encryption == nil || cfg.Encryption.Active != "entry-1" {
			t.Fatalf("distributed member %s omitted encryption", member.Name)
		}
	}
	if !groups[0] || !groups[1] {
		t.Fatal("fixture must cover encrypted Citus coordinator and worker")
	}
}

func TestEncryptedBackupDeletionRequiresUnlockedMember(t *testing.T) {
	p, rc, backend := setup(t, "single")
	s := converge(t, p, rc)
	member := s.data()[0].Name
	backend.genericOverrides = map[string]agentapi.Status{}
	for _, state := range []string{encryption.StateLocked, encryption.StateUnlocking, encryption.StateKMSUnreachable, encryption.StateUnlocked} {
		backend.genericOverrides[member] = agentapi.Status{Encryption: &agentapi.EncryptionStatus{State: state}}
		err := requireUnlockedBackupMember(t.Context(), rc, member)
		if state == encryption.StateUnlocked {
			if err != nil {
				t.Fatal(err)
			}
		} else if !errors.Is(err, engine.ErrUnavailable) || !strings.Contains(err.Error(), "encrypted backup deletion needs an unlocked member") {
			t.Fatalf("locked member was not rejected retryably: %v", err)
		}
	}
}

func TestEncryptedRetainedDeletionPreservesInventory(t *testing.T) {
	p, rc, _ := backupFixture(t, "single")
	backup := &domain.Backup{
		Namespace: "default", Cluster: rc.Cluster.Name, Name: "retained", Storage: "archive",
		EncryptionEntry: "entry-1",
		Postgres:        &domain.PostgresBackup{Label: "20261017-021859F", Repository: "prefix/postgres/default/demo-retired"},
	}
	if err := rc.Store.CreateBackup(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	storage, err := p.backupStorage(t.Context(), rc, backup.Storage, backup.Namespace)
	if err != nil {
		t.Fatal(err)
	}
	err = p.DeleteRetainedBackup(t.Context(), *storage, *backup)
	if !errors.Is(err, engine.ErrConflict) || !strings.Contains(err.Error(), "delete the whole repository") {
		t.Fatalf("encrypted retained set deletion not refused: %v", err)
	}
	if _, err = rc.Store.GetBackup(t.Context(), rc.Cluster.Ref(), backup.Name); err != nil {
		t.Fatal("encrypted backup inventory was removed", err)
	}
}

func TestEncryptedStatusRequiresUnlockedData(t *testing.T) {
	for _, state := range []string{"", encryption.StateLocked, encryption.StateUnlocking, "unknown", encryption.StateUnlocked} {
		t.Run(state, func(t *testing.T) {
			p, rc, b := setup(t, "single")
			s := converge(t, p, rc)
			rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
			b.genericOverrides = map[string]agentapi.Status{}
			for _, m := range s.data() {
				report := &agentapi.EncryptionStatus{State: state}
				if state == "" {
					report = nil
				}
				b.genericOverrides[m.Name] = agentapi.Status{ConfigVersion: m.ConfigVersion, Encryption: report}
			}
			status, err := p.Status(t.Context(), rc)
			if err != nil {
				t.Fatal(err)
			}
			if state != encryption.StateUnlocked {
				if status.Phase == domain.PhaseReady {
					t.Fatal("locked or unknown member counted Ready")
				}
				for _, m := range status.Members {
					if m.Set == "postgres" && m.Health {
						t.Fatalf("native health overrode encryption fence: %+v", m)
					}
				}
			} else if status.Phase != domain.PhaseReady {
				t.Fatalf("unlocked member not Ready: %+v", status)
			}
		})
	}
}

func TestEncryptionVersionSupportMatchesValidation(t *testing.T) {
	p := New(Options{})
	for _, version := range []string{"", "16.15.1", "17.10.1", "17.11.1", "18.4.1", "18.6.1", "18.7.1", "18"} {
		valid := p.ValidateEncryption(domain.ClusterSpec{Version: version, Encryption: &domain.EncryptionSpec{}}) == nil
		if p.SupportsEncryption(version) != valid {
			t.Fatalf("catalog and validation disagree for %q", version)
		}
	}
}

func TestEncryptionPostgres18RequiresQualifiedVersion(t *testing.T) {
	p := New(Options{})
	for _, version := range []string{"18", "18.4.1", "18.7.1"} {
		spec := domain.ClusterSpec{Version: version, Encryption: &domain.EncryptionSpec{}}
		err := p.ValidateEncryption(spec)
		if err == nil || !strings.Contains(err.Error(), "encryption on PostgreSQL 18 requires 18.6.1") || p.SupportsEncryption(version) {
			t.Fatalf("unqualified encrypted version admitted: %s: %v", version, err)
		}
		if err := p.ValidateEncryption(domain.ClusterSpec{Version: version}); err != nil {
			t.Fatalf("plain version changed: %v", err)
		}
	}
	for _, version := range []string{"17.10.1", "17.11.1", "18.6.1"} {
		if !p.SupportsEncryption(version) {
			t.Fatalf("qualified catalog capability missing: %s", version)
		}
	}
	p2, rc, _ := setup(t, "single")
	s := converge(t, p2, rc)
	rc.Cluster.Spec.Version = "18.4.1"
	rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
	for _, m := range s.data() {
		if _, err := p2.runtimeSpec(rc, m); err == nil {
			t.Fatal("unqualified preparation admitted")
		}
	}
}

func TestEncryptedLockedLeaderCannotServeProxyWriter(t *testing.T) {
	p, rc, b := setup(t, "ha")
	s := converge(t, p, rc)
	rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
	b.genericOverrides = map[string]agentapi.Status{}
	for _, m := range s.data() {
		st, err := live(t.Context(), rc, m.Name)
		if err != nil {
			t.Fatal(err)
		}
		state := encryption.StateUnlocked
		if st.Role == "primary" {
			state = encryption.StateLocked
		}
		b.genericOverrides[m.Name] = agentapi.Status{ConfigVersion: m.ConfigVersion, Encryption: &agentapi.EncryptionStatus{State: state}}
	}
	status, err := p.Status(t.Context(), rc)
	if err != nil {
		t.Fatal(err)
	}
	if status.Phase == domain.PhaseReady {
		t.Fatal("locked leader counted as a writer")
	}
	for _, member := range status.Members {
		if (member.Set == "proxy" || member.Role == "primary") && member.Health {
			t.Fatalf("locked primary advertised a serving writer: %+v", member)
		}
	}
}

func TestEncryptedSlotWALRetentionDefault(t *testing.T) {
	for _, topology := range []string{"single", "ha", "distributed"} {
		for _, encrypted := range []bool{false, true} {
			for _, diskGB := range []float64{5, 50} {
				for _, override := range []string{"", "256MB", "-1"} {
					t.Run(fmt.Sprintf("%s/encrypted=%t/disk=%g/override=%s", topology, encrypted, diskGB, override), func(t *testing.T) {
						var p *Core
						var rc *engine.Context
						if topology == "distributed" {
							p, rc, _, _ = setupDistributed(t, 1)
						} else {
							p, rc, _ = setup(t, topology)
						}
						options, err := p.parseOptions(rc.Cluster.Spec.EngineOptions)
						if err != nil {
							t.Fatal(err)
						}
						options.Parameters = map[string]string{"work_mem": "8MB"}
						if override != "" {
							options.Parameters["max_slot_wal_keep_size"] = override
						}
						rc.Cluster.Spec.EngineOptions, err = json.Marshal(options)
						if err != nil {
							t.Fatal(err)
						}
						rc.Cluster.Spec.Components.Engine.Resources.MinDisk = diskGB
						rc.Cluster.Spec.Components.Engine.Resources.MaxDisk = diskGB
						s := converge(t, p, rc)
						if encrypted {
							rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
							rc.Encryption = postgresEncryptionSource{}
						}
						originalOptions := string(rc.Cluster.Spec.EngineOptions)
						roles := map[string]bool{}
						for _, member := range s.Members {
							roles[member.Role] = true
							config, err := p.MemberConfig(t.Context(), rc, member.Name)
							if err != nil {
								t.Fatal(err)
							}
							var spec pgspec.Spec
							if err := json.Unmarshal(config.EngineSpec, &spec); err != nil {
								t.Fatal(err)
							}
							if member.Role != "data" {
								if spec.Postgres != nil || config.Encryption != nil {
									t.Fatalf("proxy %s received database configuration", member.Name)
								}
								continue
							}
							want := override
							if want == "" && encrypted {
								if diskGB == 5 {
									want = "1024MB"
								} else {
									want = "10240MB"
								}
							}
							if got := spec.Postgres.Parameters["max_slot_wal_keep_size"]; got != want {
								t.Fatalf("member %s retention=%q, want %q", member.Name, got, want)
							}
							if spec.Postgres.Parameters["work_mem"] != "8MB" {
								t.Fatal("retention default replaced operator parameters")
							}
							if string(member.Options) != originalOptions {
								t.Fatal("rendering mutated member options")
							}
						}
						if !roles["data"] || !roles["proxy"] {
							t.Fatal("fixture must cover both data and proxy roles")
						}
						if string(rc.Cluster.Spec.EngineOptions) != originalOptions {
							t.Fatal("rendering mutated cluster options")
						}
					})
				}
			}
		}
	}
}

func TestEncryptedSlotWALRetentionFollowsAcknowledgedVolumeResize(t *testing.T) {
	p, rc, b := setup(t, "single")
	rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
	rc.Encryption = postgresEncryptionSource{}
	// Unlike rendering-only tests, both convergence passes need a live,
	// unlocked encrypted writer; an ONLINE proxy backend alone is not enough.
	b.unlockedEncryption = true
	s := converge(t, p, rc)
	rc.Backend = growthRecoveryBackend{b}
	member := s.data()[0]
	retention := func(want string) {
		t.Helper()
		cfg, err := p.MemberConfig(t.Context(), rc, member.Name)
		if err != nil {
			t.Fatal(err)
		}
		var spec pgspec.Spec
		if err := json.Unmarshal(cfg.EngineSpec, &spec); err != nil {
			t.Fatal(err)
		}
		if got := spec.Postgres.Parameters["max_slot_wal_keep_size"]; got != want {
			t.Fatalf("retention=%q, want %q", got, want)
		}
	}
	retention("1024MB")
	rc.Cluster.Spec.Components.Engine.Resources.MinDisk = 50
	rc.Cluster.Spec.Components.Engine.Resources.MaxDisk = 50
	rc.Cluster.Generation++
	retention("1024MB")
	if _, err := p.Sync(t.Context(), rc); err != nil {
		t.Fatal(err)
	}
	current, err := load(rc.Cluster)
	if err != nil {
		t.Fatal(err)
	}
	if current.Pending == nil || current.Pending.Action != "resize-volume" ||
		current.Pending.Member != member.Name ||
		current.Pending.Resources != (domain.Resources{MinDisk: 50, MaxDisk: 50}) {
		t.Fatalf("fixture did not submit the requested volume growth: %+v", current.Pending)
	}
	if current.find(member.Name).Disk != member.Disk {
		t.Fatal("volume bounds acknowledged before the operation receipt")
	}
	retention("1024MB")
	resized := converge(t, p, rc)
	if resized.Pending != nil || resized.find(member.Name).Disk != (domain.Resources{MinDisk: 50, MaxDisk: 50}) {
		t.Fatal("volume growth did not checkpoint the acknowledged bounds")
	}
	retention("10240MB")
	// Rendering must parse fresh options rather than retain the injected map.
	rc.Cluster.Spec.Encryption = nil
	retention("")
}

func TestEncryptedSlotWALRetentionUsesDesiredVolumeBeforeCheckpoint(t *testing.T) {
	p, rc, _ := setup(t, "single")
	s := converge(t, p, rc)
	rc.Cluster.Spec.Encryption = &domain.EncryptionSpec{}
	rc.Encryption = postgresEncryptionSource{}
	member := s.data()[0]
	member.Disk = domain.Resources{}
	member.Resources.MinDisk, member.Resources.MaxDisk = 1, 3
	rc.Cluster.Spec.Components.Engine.Resources.MinDisk = 50
	rc.Cluster.Spec.Components.Engine.Resources.MaxDisk = 100
	if err := save(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	cfg, err := p.MemberConfig(t.Context(), rc, member.Name)
	if err != nil {
		t.Fatal(err)
	}
	var spec pgspec.Spec
	if err := json.Unmarshal(cfg.EngineSpec, &spec); err != nil {
		t.Fatal(err)
	}
	if got := spec.Postgres.Parameters["max_slot_wal_keep_size"]; got != "10240MB" {
		t.Fatalf("retention=%q, want desired volume minimum rather than runtime or autoscaling maximum", got)
	}
	member.Disk = domain.Resources{MinDisk: 1, MaxDisk: 100}
	if err := save(rc.Cluster, s); err != nil {
		t.Fatal(err)
	}
	cfg, err = p.MemberConfig(t.Context(), rc, member.Name)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(cfg.EngineSpec, &spec); err != nil {
		t.Fatal(err)
	}
	if got := spec.Postgres.Parameters["max_slot_wal_keep_size"]; got != "1024MB" {
		t.Fatalf("retention=%q, want 1 GiB floor on the current volume minimum", got)
	}
}
