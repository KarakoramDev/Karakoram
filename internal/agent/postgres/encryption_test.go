// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"gopkg.in/yaml.v3"
)

func encryptedSpec() pgspec.Spec {
	s := testSpec()
	s.Encryption = &pgspec.TDE{BrokerURL: "https://127.0.0.1:8215", TokenFile: "/runtime/broker-access", CAFile: "/runtime/broker-ca.pem", ActiveEntry: "own", BackupKey: func(entry, purpose string) ([]byte, error) {
		if purpose != encryption.PurposePgBackRest {
			return nil, errors.New("wrong purpose")
		}
		key := make([]byte, 32)
		if entry == "source" {
			key[0] = 1
		}
		return key, nil
	}}
	return s
}

// beginEncryptionBootstrap writes the local-initdb pending marker the way the
// rendered initdb wrappers do.
func beginEncryptionBootstrap(s pgspec.Spec, p paths) error {
	if s.Encryption == nil {
		return nil
	}
	unlock, err := lockEncryptionBootstrap(p)
	if err != nil {
		return err
	}
	defer unlock()
	return durableJSON(filepath.Join(p.root, encryptionBootstrapPending), true)
}

func TestEncryptionRendering(t *testing.T) {
	for _, topology := range []string{pgspec.TopologySingle, pgspec.TopologyHA, pgspec.TopologyDistributed} {
		t.Run(topology, func(t *testing.T) {
			s := encryptedSpec()
			s.Topology = topology
			s.Backup = &pgspec.Backup{Repository: pgspec.Repository{Stanza: "kk", EncryptionEntry: "own"}}
			s.Postgres.SharedPreloadLibraries = []string{"pg_stat_statements", "pg_tde"}
			s.Etcd = &pgspec.Etcd{}
			if topology == pgspec.TopologyDistributed {
				s.Citus = &pgspec.Citus{Database: "app"}
			}
			p := dataPaths("/runtime")
			conf := renderPostgres(s, p)
			for _, want := range []string{"pg_tde.cipher = 'aes_256'", "pg_tde.wal_encrypt = 'on'", "pg_tde.enforce_encryption = 'on'", "default_table_access_method = 'tde_heap'", "pg_tde_archive_decrypt %f %p", "archive-push %%p"} {
				if !strings.Contains(conf, want) {
					t.Errorf("missing %q", want)
				}
			}
			if topology == pgspec.TopologyDistributed && !strings.Contains(conf, "citus,pg_tde,pg_stat_statements") {
				t.Fatal("Citus must preload before pg_tde")
			}
			repo := renderRepository(s.Backup.Repository, p, "", "postgres")
			if !strings.Contains(repo, "repo1-cipher-type=aes-256-cbc") || !strings.Contains(repo, "checksum-page=n") || strings.Contains(repo, "cipher-pass") {
				t.Fatal("invalid encrypted repository config")
			}
			raw, _ := json.Marshal(s)
			if strings.Contains(string(raw), "BrokerURL") || strings.Contains(string(raw), "BackupKey") {
				t.Fatal("runtime leaked into member payload")
			}
			if topology != pgspec.TopologySingle {
				rendered, err := renderPatroni(s, p)
				if err != nil {
					t.Fatal(err)
				}
				var document map[string]any
				if err = yaml.Unmarshal([]byte(rendered), &document); err != nil {
					t.Fatal(err)
				}
				for _, want := range []string{"pg_basebackup: /runtime/karakoram/postgres/pg_tde_basebackup", "pg_rewind: /runtime/karakoram/postgres/pg_tde_rewind", "archive-get %%f %%p"} {
					if !strings.Contains(rendered, want) {
						t.Errorf("missing Patroni %q", want)
					}
				}
				if strings.Contains(rendered, "encrypt-wal:") {
					t.Fatal("stream-only WAL encryption option bypasses fetched native WAL")
				}
				guard := renderInitDBGuard(s, p)
				if strings.Contains(guard, "exec '/usr/lib/postgresql/17/bin/initdb'") || !strings.Contains(guard, "bootstrap-encryption.sh") {
					t.Fatal("initdb guard bypasses encryption bootstrap")
				}
			}
			script := encryptionBootstrapScript(s, p)
			for _, want := range []string{"listen_addresses=", "pg_tde.wal_encrypt=off", "default_table_access_method=heap", "-d template1", "-m fast -w stop"} {
				if !strings.Contains(script, want) {
					t.Errorf("bootstrap missing %q", want)
				}
			}
			sql, err := encryptionBootstrapSQL(s, p)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(sql, "pg_tde_add_global_key_provider_vault_v2('karakoram'") || strings.Index(sql, "set_server_key") > strings.Index(sql, "set_default_key") {
				t.Fatal("wrong provider/key bootstrap ordering")
			}
			if strings.Contains(sql, s.Encryption.TokenFile) || strings.Contains(sql, s.Encryption.CAFile) || !strings.Contains(sql, "'../broker-access'") {
				t.Fatal("physical copies would retain source member broker paths")
			}
			for _, tool := range []string{"pg_tde_basebackup", "pg_tde_rewind"} {
				script := encryptionToolScript(s, p, tool)
				if !strings.Contains(script, "cd \"$target\"") || !strings.Contains(script, "--target-pgdata=*") {
					t.Fatalf("%s does not resolve relocated provider paths", tool)
				}
			}
		})
	}
}

func TestEncryptionRestoreKeys(t *testing.T) {
	s := encryptedSpec()
	s.Backup = &pgspec.Backup{Repository: pgspec.Repository{EncryptionEntry: "own"}}
	s.Bootstrap = &pgspec.Bootstrap{Method: "restore", Restore: &pgspec.Restore{Source: pgspec.Repository{Stanza: "kk", EncryptionEntry: "source"}}}
	env, err := processCipherEnv(s)
	if err != nil {
		t.Fatal(err)
	}
	if len(env) != 2 || strings.SplitN(env[0], "=", 2)[1] == strings.SplitN(env[1], "=", 2)[1] || !strings.HasPrefix(env[1], "KARAKORAM_RESTORE_CIPHER_PASS=") {
		t.Fatal("source repository key not isolated")
	}
	p := dataPaths(t.TempDir())
	script := strings.Replace(encryptedPgBackRestScript(s, p), `exec /usr/bin/pgbackrest "$@"`, `printf '%s' "$PGBACKREST_REPO1_CIPHER_PASS"`, 1)
	for _, tc := range []struct {
		config string
		key    string
	}{
		{"pgbackrest.conf", strings.SplitN(env[0], "=", 2)[1]},
		{"pgbackrest-restore.conf", strings.SplitN(env[1], "=", 2)[1]},
	} {
		cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", script, "pgbackrest-child", "--config="+filepath.Join(p.root, tc.config))
		cmd.Env = append(os.Environ(), env...)
		out, err := cmd.CombinedOutput()
		if err != nil || string(out) != tc.key {
			t.Fatalf("%s selected wrong repository key: %v", tc.config, err)
		}
		direct, err := backupCipherEnv(s, p, []string{"--config=" + filepath.Join(p.root, tc.config)})
		if err != nil || strings.SplitN(direct[0], "=", 2)[1] != tc.key {
			t.Fatalf("%s selected wrong direct-execution key: %v", tc.config, err)
		}
	}
	s.Bootstrap.Restore.Source.EncryptionEntry = ""
	if _, err = processCipherEnv(s); err == nil {
		t.Fatal("accepted encrypted restore without provenance")
	}
}

func TestUnencryptedRenderingHasNoEncryption(t *testing.T) {
	s := testSpec()
	p := dataPaths("/runtime")
	if strings.Contains(renderPostgres(s, p), "pg_tde") {
		t.Fatal("unencrypted config changed")
	}
	if strings.Contains(renderRepository(pgspec.Repository{}, p, "", "postgres"), "cipher") {
		t.Fatal("unencrypted repository changed")
	}
	if env, err := processCipherEnv(s); err != nil || len(env) != 0 {
		t.Fatal("unencrypted process environment changed")
	}
}

func TestEncryptedAdditionalRepositories(t *testing.T) {
	s := encryptedSpec()
	s.Backup = &pgspec.Backup{
		Repository:             pgspec.Repository{EncryptionEntry: "own"},
		AdditionalRepositories: []pgspec.Repository{{EncryptionEntry: "own"}},
	}
	files, err := render(s, dataPaths("/runtime"), nil)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	child := false
	for _, file := range files {
		if file.name == "pgbackrest-child" {
			child = strings.Contains(file.content, "export PGBACKREST_REPO2_CIPHER_PASS=\"$PGBACKREST_REPO1_CIPHER_PASS\"") && !strings.Contains(file.content, "AAAAAAAA")
		}
		if file.name != "pgbackrest.conf" {
			continue
		}
		found = true
		if strings.Count(file.content, "cipher-type=aes-256-cbc") != 2 || strings.Count(file.content, "checksum-page=n") != 1 || strings.Contains(file.content, "cipher-pass") {
			t.Fatal("repository cipher or page-checksum settings are inconsistent")
		}
	}
	env, err := processCipherEnv(s)
	if err != nil || len(env) != 2 || !strings.HasPrefix(env[1], "PGBACKREST_REPO2_CIPHER_PASS=") || !found || !child {
		t.Fatal("additional repository passphrase not delivered via child environment", err)
	}
}

func TestEncryptedRecoveryHBA(t *testing.T) {
	for _, clientCIDRs := range [][]string{nil, {"127.0.0.1/32", "::1/128"}} {
		for _, fenced := range []bool{false, true} {
			for _, restore := range []bool{false, true} {
				s := encryptedSpec()
				s.Topology = pgspec.TopologyHA
				s.Peers = []pgspec.Peer{{Name: "member", Host: "member.invalid"}}
				s.Postgres.ClientCIDRs = clientCIDRs
				s.Postgres.RecoveryClientsHeld = fenced
				s.Bootstrap = nil
				if restore {
					s.Bootstrap = &pgspec.Bootstrap{Method: "restore"}
				}
				rules := strings.Join(hba(s), "\n")
				if strings.Contains(rules, "member.invalid") {
					t.Fatal("metadata session still relies on reverse DNS")
				}
				cidrs := clientCIDRs
				if len(cidrs) == 0 {
					cidrs = []string{"0.0.0.0/0", "::/0"}
				}
				for _, cidr := range cidrs {
					want := "hostssl postgres " + s.Replication.Username + " " + cidr + " scram-sha-256 clientcert=verify-ca"
					replication := "hostssl replication " + s.Replication.Username + " " + cidr + " scram-sha-256"
					if strings.Contains(rules, want) != (fenced || restore) || !strings.Contains(rules, replication) {
						t.Fatalf("unexpected metadata/replication admission fenced=%v restore=%v: %s", fenced, restore, rules)
					}
					client := strings.Contains(rules, " all all "+cidr+" ")
					if client != (!fenced && !restore) {
						t.Fatalf("unexpected client admission fenced=%v restore=%v: %s", fenced, restore, rules)
					}
				}
				if !fenced && !restore && strings.Contains(rules, "hostssl postgres "+s.Replication.Username) {
					t.Fatal("unfenced metadata admission must use the existing client rules")
				}
				s.Encryption = nil
				if strings.Contains(strings.Join(hba(s), "\n"), "hostssl postgres "+s.Replication.Username) {
					t.Fatal("unencrypted HBA changed")
				}
			}
		}
	}
}

func TestEncryptedBootstrapResumeReceipt(t *testing.T) {
	s := encryptedSpec()
	p := dataPaths(t.TempDir())
	if err := os.MkdirAll(p.root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(p.pgdata, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p.pgdata, "PG_VERSION"), []byte("17"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := beginEncryptionBootstrap(s, p); err != nil {
		t.Fatal(err)
	}
	// No Node is supplied: rerunning initdb would fail before this script.
	script := encryptionReceiptScript(p)
	if err := os.WriteFile(filepath.Join(p.root, "bootstrap-encryption.sh"), []byte(script), 0600); err != nil {
		t.Fatal(err)
	}
	if err := initSingle(t.Context(), nil, s, p); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(p.root, encryptionBootstrapPending)); !os.IsNotExist(err) {
		t.Fatalf("completed bootstrap retained pending provenance: %v", err)
	}
	if err := os.Remove(filepath.Join(p.root, "bootstrap-encryption.sh")); err != nil {
		t.Fatal(err)
	}
	if err := initSingle(t.Context(), nil, s, p); err != nil {
		t.Fatal("successful bootstrap repeated", err)
	}
}

func TestEncryptedExistingMemberWithoutLocalInitDBProvenance(t *testing.T) {
	for _, topology := range []string{pgspec.TopologyHA, pgspec.TopologyDistributed} {
		t.Run(topology, func(t *testing.T) {
			s := encryptedSpec()
			s.Topology = topology
			// Neither the bootstrap method nor an empty seed name proves this
			// volume came from initdb; replicas receive the same configuration.
			s.Bootstrap = &pgspec.Bootstrap{Method: "initdb", AllowInitDB: true}
			p := dataPaths(t.TempDir())
			if err := os.MkdirAll(p.pgdata, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(p.pgdata, "PG_VERSION"), []byte("17"), 0600); err != nil {
				t.Fatal(err)
			}
			// No bootstrap script or native binaries exist. Resumption must be
			// a no-op even when a physical copy predates completion receipts.
			if err := initializeEncryption(t.Context(), s, p); err != nil {
				t.Fatal("existing physical copy triggered local bootstrap", err)
			}
		})
	}
}

func TestEncryptedLocalInitDBInterruptionResumes(t *testing.T) {
	s, p, guard := haInitDBFixture(t, false)
	s.Encryption = encryptedSpec().Encryption
	pending := filepath.Join(p.root, encryptionBootstrapPending)
	native, err := os.ReadFile(filepath.Join(s.BinDir, "initdb"))
	if err != nil {
		t.Fatal(err)
	}
	// The pending receipt must be durable before the real initdb boundary.
	if err := os.WriteFile(filepath.Join(s.BinDir, "initdb"), []byte("#!/bin/sh\nset -eu\ntest -f "+shellQuote(pending)+"\n"+string(native)), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(guard, []byte(renderInitDBGuard(s, p)), 0700); err != nil {
		t.Fatal(err)
	}
	bootstrap := filepath.Join(p.root, "bootstrap-encryption.sh")
	if err := os.WriteFile(bootstrap, []byte("#!/bin/sh\nexit 23\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := exec.CommandContext(t.Context(), guard, "-D", p.pgdata).Run(); err == nil {
		t.Fatal("bootstrap interruption fixture succeeded")
	}
	if _, err := os.Stat(pending); err != nil {
		t.Fatal("interrupted local initdb lost its provenance", err)
	}
	if err := os.WriteFile(bootstrap, []byte("#!/bin/sh\nset -eu\n"+encryptionReceiptScript(p)), 0700); err != nil {
		t.Fatal(err)
	}
	// The native attempt receipt refuses a second initdb; resumption uses the
	// private bootstrap directly and still works after bootstrap config removal.
	s.Bootstrap = nil
	if err := initializeEncryption(t.Context(), s, p); err != nil {
		t.Fatal(err)
	}
	calls, err := os.ReadFile(filepath.Join(p.root, "native-calls"))
	if err != nil || string(calls) != "called\n" {
		t.Fatalf("resumption reran initdb: %q %v", calls, err)
	}
	if _, err := os.Stat(pending); !os.IsNotExist(err) {
		t.Fatalf("successful bootstrap retained pending provenance: %v", err)
	}
	if err := os.Remove(bootstrap); err != nil {
		t.Fatal(err)
	}
	if err := initializeEncryption(t.Context(), s, p); err != nil {
		t.Fatal("completed local bootstrap repeated", err)
	}
}

func TestEncryptedPhysicalSeedReceipts(t *testing.T) {
	for _, topology := range []string{pgspec.TopologyHA, pgspec.TopologyDistributed} {
		for _, method := range []string{"replica-restore.sh", "bootstrap-restore.sh"} {
			for _, result := range []string{"success", "failure"} {
				t.Run(topology+"/"+method+"/"+result, func(t *testing.T) {
					s := encryptedSpec()
					s.Topology = topology
					s.Etcd = &pgspec.Etcd{}
					if topology == pgspec.TopologyDistributed {
						s.Citus = &pgspec.Citus{Database: "app"}
					}
					s.Backup = &pgspec.Backup{Repository: pgspec.Repository{Stanza: "kk", EncryptionEntry: "own"}}
					s.Postgres.PgBackRestReplicas = true
					if method == "bootstrap-restore.sh" {
						s.Bootstrap = &pgspec.Bootstrap{Method: "restore", Generation: 7, Restore: &pgspec.Restore{Source: s.Backup.Repository}}
					}
					p := dataPaths(t.TempDir())
					for _, dir := range []string{p.pgdata, p.root} {
						if err := os.MkdirAll(dir, 0700); err != nil {
							t.Fatal(err)
						}
					}
					if err := os.WriteFile(filepath.Join(p.pgdata, "PG_VERSION"), []byte("17"), 0600); err != nil {
						t.Fatal(err)
					}
					if err := beginEncryptionBootstrap(s, p); err != nil {
						t.Fatal(err)
					}
					files, err := render(s, p, nil)
					if err != nil {
						t.Fatal(err)
					}
					var script, patroni string
					for _, file := range files {
						if file.name == method {
							script = file.content
						}
						if file.name == "patroni.yml" {
							patroni = file.content
						}
					}
					if script == "" || strings.Contains(script, "bootstrap-encryption.sh") {
						t.Fatal("physical seeding omitted its receipt wrapper or invoked local SQL")
					}
					if method == "replica-restore.sh" && !strings.Contains(patroni, filepath.Join(p.root, method)) {
						t.Fatal("Patroni bypassed the replica receipt wrapper")
					}
					binary := filepath.Join(p.root, "pgbackrest-child")
					body := "#!/bin/sh\nexit 0\n"
					if result == "failure" {
						body = "#!/bin/sh\nexit 23\n"
					}
					if err := os.WriteFile(binary, []byte(body), 0700); err != nil {
						t.Fatal(err)
					}
					script = strings.Replace(script, "/usr/bin/pgbackrest", shellQuote(binary), 1)
					path := filepath.Join(p.root, method)
					if err := os.WriteFile(path, []byte(script), 0700); err != nil {
						t.Fatal(err)
					}
					output, err := exec.CommandContext(t.Context(), path).CombinedOutput()
					if (err != nil) != (result == "failure") {
						t.Fatalf("physical seed: %s %v", output, err)
					}
					_, err = os.Stat(filepath.Join(p.root, encryptionBootstrapReceipt))
					if (err == nil) != (result == "success") {
						t.Fatalf("completion receipt did not match native success: %v", err)
					}
					if _, err := os.Stat(filepath.Join(p.root, encryptionBootstrapPending)); !os.IsNotExist(err) {
						t.Fatalf("physical copy retained obsolete local initdb provenance: %v", err)
					}
					if method == "bootstrap-restore.sh" && result == "success" && appliedBootstrapGeneration(p) != 7 {
						t.Fatal("Patroni restore lost its generation receipt")
					}
					s.Bootstrap = &pgspec.Bootstrap{Method: "initdb"}
					if err := initializeEncryption(t.Context(), s, p); err != nil {
						t.Fatal("physical copy ran local bootstrap on next apply", err)
					}
				})
			}
		}
	}
}

func TestEncryptedBootstrapLockRendering(t *testing.T) {
	s := encryptedSpec()
	s.Bootstrap = &pgspec.Bootstrap{Method: "initdb", AllowInitDB: true}
	p := dataPaths("/runtime")
	for name, script := range map[string]string{
		"guard":     renderInitDBGuard(s, p),
		"bootstrap": encryptionBootstrapScript(s, p),
	} {
		lock := strings.Index(script, "flock -x 9")
		if lock < 0 || !strings.Contains(script, filepath.Join(p.root, encryptionBootstrapLock)) {
			t.Fatalf("%s does not take the bootstrap lock", name)
		}
		for _, marker := range []string{encryptionBootstrapReceipt, encryptionBootstrapPending} {
			if strings.Index(script, marker) < lock {
				t.Fatalf("%s checks %s before locking", name, marker)
			}
		}
	}
	for name, script := range map[string]string{
		"receipt": encryptionReceiptScript(p),
		"clear":   encryptionClearPendingScript(p),
		"seed":    encryptionToolScript(s, p, "pg_tde_basebackup"),
	} {
		lock := strings.Index(script, "flock -x 9")
		if lock < 0 || strings.Index(script, "rm -f --") < lock {
			t.Fatalf("%s clears provenance without locking", name)
		}
	}
}

func TestEncryptedConcurrentBootstrap(t *testing.T) {
	s, p, guard := haInitDBFixture(t, false)
	s.Encryption = encryptedSpec().Encryption
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	write := func(path, body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	waitFile := func(path string) {
		t.Helper()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			if _, err := os.Stat(path); err == nil {
				return
			} else if !os.IsNotExist(err) {
				t.Fatal(err)
			}
			select {
			case <-ctx.Done():
				t.Fatalf("waiting for %s: %v", filepath.Base(path), ctx.Err())
			case <-ticker.C:
			}
		}
	}
	native, err := os.ReadFile(filepath.Join(s.BinDir, "initdb"))
	if err != nil {
		t.Fatal(err)
	}
	initReady := filepath.Join(p.root, "init-ready")
	initRelease := filepath.Join(p.root, "init-release")
	ready := filepath.Join(p.root, "bootstrap-ready")
	release := filepath.Join(p.root, "bootstrap-release")
	calls := filepath.Join(p.root, "postmaster-calls")
	running := filepath.Join(p.root, "postmaster-running")
	write(filepath.Join(s.BinDir, "initdb"), string(native)+
		"touch "+shellQuote(initReady)+"\nwhile [ ! -e "+shellQuote(initRelease)+" ]; do sleep 0.01; done\n")
	write(filepath.Join(s.BinDir, "pg_ctl"), "#!/bin/sh\nset -eu\nfor action in \"$@\"; do :; done\n"+
		"printf '%s\\n' \"$action\" >> "+shellQuote(calls)+"\n"+
		"case \"$action\" in\nstatus) test -e "+shellQuote(running)+" ;;\n"+
		"start) touch "+shellQuote(running)+" ;;\nstop) rm -f "+shellQuote(running)+" ;;\nesac\n")
	write(filepath.Join(s.BinDir, "psql"), "#!/bin/sh\nset -eu\ntouch "+shellQuote(ready)+
		"\nwhile [ ! -e "+shellQuote(release)+" ]; do sleep 0.01; done\n")
	script := filepath.Join(p.root, "bootstrap-encryption.sh")
	write(script, encryptionBootstrapScript(s, p))
	write(guard, renderInitDBGuard(s, p))
	first := exec.CommandContext(ctx, "/bin/sh", guard, "-D", p.pgdata)
	if err := first.Start(); err != nil {
		t.Fatal(err)
	}
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.Wait() }()
	defer func() {
		os.WriteFile(initRelease, nil, 0600)
		os.WriteFile(release, nil, 0600)
	}()
	waitFile(initReady)
	var retry *agent.RetryableApplyError
	if err := initializeEncryption(ctx, s, p); !errors.As(err, &retry) {
		t.Fatalf("apply did not retry during initdb: %v", err)
	}
	write(initRelease, "")
	waitFile(ready)
	if err := initializeEncryption(ctx, s, p); !errors.As(err, &retry) {
		t.Fatalf("apply did not retry during bootstrap: %v", err)
	}
	secondReady := filepath.Join(p.root, "second-ready")
	second := exec.CommandContext(ctx, "/bin/sh", "-c", "touch "+shellQuote(secondReady)+"\nexec /bin/sh "+shellQuote(script))
	if err := second.Start(); err != nil {
		t.Fatal(err)
	}
	secondDone := make(chan error, 1)
	go func() { secondDone <- second.Wait() }()
	waitFile(secondReady)
	select {
	case err := <-secondDone:
		t.Fatalf("second bootstrap did not wait: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	write(release, "")
	for _, done := range []<-chan error{firstDone, secondDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	got, err := os.ReadFile(calls)
	if err != nil || string(got) != "status\nstart\nstop\n" {
		t.Fatalf("concurrent bootstrap touched the postmaster: %q %v", got, err)
	}
	for _, name := range encryptionBootstrapObsoleteFiles {
		if _, err := os.Stat(filepath.Join(p.root, name)); !os.IsNotExist(err) {
			t.Fatalf("successful bootstrap retained output %s: %v", name, err)
		}
	}
	// Even stale pending provenance must not override a completion receipt.
	write(filepath.Join(p.root, encryptionBootstrapPending), "true\n")
	if err := os.Remove(script); err != nil {
		t.Fatal(err)
	}
	if err := initializeEncryption(ctx, s, p); err != nil {
		t.Fatal("completed receipt did not prevent bootstrap", err)
	}
}

func TestEncryptedBootstrapSuperseded(t *testing.T) {
	for _, receipt := range []bool{false, true} {
		t.Run(map[bool]string{false: "pending-removed", true: "receipt-published"}[receipt], func(t *testing.T) {
			s := encryptedSpec()
			p := dataPaths(t.TempDir())
			if err := os.MkdirAll(p.root, 0700); err != nil {
				t.Fatal(err)
			}
			if receipt {
				if err := beginEncryptionBootstrap(s, p); err != nil {
					t.Fatal(err)
				}
				if err := durableJSON(filepath.Join(p.root, encryptionBootstrapReceipt), true); err != nil {
					t.Fatal(err)
				}
			}
			script := filepath.Join(p.root, "bootstrap-encryption.sh")
			if err := os.WriteFile(script, []byte(encryptionBootstrapScript(s, p)), 0700); err != nil {
				t.Fatal(err)
			}
			// No PostgreSQL binaries exist: superseded attempts must exit before
			// even probing the postmaster.
			if output, err := exec.CommandContext(t.Context(), "/bin/sh", script).CombinedOutput(); err != nil {
				t.Fatalf("superseded bootstrap touched PostgreSQL: %s %v", output, err)
			}
		})
	}
}

func TestEncryptedBootstrapLockNotInherited(t *testing.T) {
	s := encryptedSpec()
	p := dataPaths(t.TempDir())
	s.BinDir = filepath.Join(p.root, "bin")
	if err := os.MkdirAll(s.BinDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := beginEncryptionBootstrap(s, p); err != nil {
		t.Fatal(err)
	}
	daemonPID := filepath.Join(p.root, "daemon.pid")
	psqlPID := filepath.Join(p.root, "psql.pid")
	for _, path := range []string{daemonPID, psqlPID} {
		t.Cleanup(func() {
			raw, err := os.ReadFile(path)
			if err != nil {
				return
			}
			pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
			if err == nil {
				syscall.Kill(pid, syscall.SIGKILL)
			}
		})
	}
	write := func(path, body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(s.BinDir, "pg_ctl"), "#!/bin/sh\nset -eu\nfor action in \"$@\"; do :; done\n"+
		"case \"$action\" in\nstatus) exit 1 ;;\n"+
		"start) sleep 30 >/dev/null 2>&1 &\nprintf '%s\\n' \"$!\" > "+shellQuote(daemonPID)+" ;;\nesac\n")
	write(filepath.Join(s.BinDir, "psql"), "#!/bin/sh\nset -eu\nprintf '%s\\n' \"$$\" > "+shellQuote(psqlPID)+"\nexec sleep 30\n")
	write(filepath.Join(p.root, "bootstrap-encryption.sh"), encryptionBootstrapScript(s, p))
	cmd := exec.CommandContext(t.Context(), "/bin/sh", filepath.Join(p.root, "bootstrap-encryption.sh"))
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if raw, err := os.ReadFile(psqlPID); err == nil && len(raw) > 0 {
			break
		} else if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		select {
		case <-deadline.C:
			t.Fatal("bootstrap did not reach the private postmaster")
		case <-ticker.C:
		}
	}
	// Prove the shell holds the lock before killing only that process.
	if unlock, err := lockEncryptionBootstrap(p); err == nil {
		unlock()
		t.Fatal("bootstrap shell did not hold the lock")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("killed bootstrap succeeded")
	}
	raw, err := os.ReadFile(daemonPID)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("private postmaster did not survive shell termination: %v", err)
	}
	unlock, err := lockEncryptionBootstrap(p)
	if err != nil {
		t.Fatalf("native child retained the bootstrap lock: %v", err)
	}
	unlock()
}

func TestEncryptedPhysicalSeedFetchRetainsWAL(t *testing.T) {
	script := encryptionToolScript(encryptedSpec(), dataPaths("/runtime"), "pg_tde_basebackup")
	slot := strings.Index(script, "pg_create_physical_replication_slot")
	export := strings.Index(script, "SELECT name FROM _karakoram.tde_bootstrap_files()")
	native := strings.Index(script, "if LC_ALL=C ")
	if slot < 0 || export <= slot || native <= export || !strings.Contains(script, "true, true") || !strings.Contains(script, "set -- \"$@\" --wal-method=fetch") {
		t.Fatal("fetched WAL must be protected before metadata export and native seeding")
	}
	metadata := strings.Index(script, "encrypted replica seed is missing native key metadata")
	if metadata <= native || strings.Contains(script, "mkdir -p pg_tde") {
		t.Fatal("native archive extraction must create metadata before its manifest is verified")
	}
	if !strings.Contains(script, "encrypted seed requires fetched native WAL, not stream encryption") {
		t.Fatal("fetch must reject streamed-WAL encryption")
	}
	if !strings.Contains(script, "kill \"$session\"") || !strings.Contains(script, "wait \"$session\"") {
		t.Fatal("seed failure must close the temporary-slot session")
	}
}

func TestEncryptedSeedNormalizesAndVerifiesWALMethod(t *testing.T) {
	type seedCase struct {
		name, proof string
		extra       []string
		success     bool
		rejected    bool
		compact     bool
	}
	cases := []seedCase{
		{name: "fetch", proof: "fetch", success: true},
		{name: "compact-target-and-dsn", proof: "fetch", success: true, compact: true},
		{name: "native-stream-regression", proof: "stream"},
		{name: "missing-native-proof", proof: "none"},
		{name: "stream-encryption-option", proof: "fetch", extra: []string{"--encrypt-wal=aes_256"}, rejected: true},
		{name: "stream-encryption-separate", proof: "fetch", extra: []string{"--encrypt-wal", "aes_256"}, rejected: true},
		{name: "stream-encryption-short", proof: "fetch", extra: []string{"-E", "aes_256"}, rejected: true},
		{name: "stream-encryption-compact", proof: "fetch", extra: []string{"-Eaes_256"}, rejected: true},
	}
	// These are the required-value options from the pinned native --help.
	// A value that resembles a WAL option must remain an opaque argument.
	for _, option := range []string{
		"-D", "--pgdata", "-F", "--format", "-i", "--incremental",
		"-r", "--max-rate", "-t", "--target", "-T", "--tablespace-mapping",
		"--waldir", "-Z", "--compress", "-c", "--checkpoint", "-l", "--label",
		"-S", "--slot", "--manifest-checksums", "--sync-method", "-d", "--dbname",
		"-h", "--host", "-p", "--port", "-s", "--status-interval", "-U", "--username",
	} {
		cases = append(cases, seedCase{name: option + "-separate-value", proof: "fetch", extra: []string{option, "-Xstream"}, success: true})
		if strings.HasPrefix(option, "--") {
			cases = append(cases, seedCase{name: option + "-equals-value", proof: "fetch", extra: []string{option + "=-Xstream"}, success: true})
		} else {
			cases = append(cases, seedCase{name: option + "-compact-value", proof: "fetch", extra: []string{option + "-Xstream"}, success: true})
		}
	}
	for _, value := range []string{"-Eaes_256", "--encrypt-wal=aes_256", "--wal-method=stream", "--pgdata=opaque", "--dbname=opaque"} {
		cases = append(cases, seedCase{name: "label-value-" + value, proof: "fetch", extra: []string{"--label", value}, success: true})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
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
while IFS= read -r line; do
  case "$line" in
    '\o '*) file=${line#* }; : >"$file" ;;
    '\! touch '*) touch "${line#*touch }" ;;
  esac
done
`)
			write(filepath.Join(s.BinDir, "pg_tde_basebackup"), `#!/bin/sh
set -eu
printf '%s\n' "$@" >"$KK_NATIVE_SEED_ARGS"
if [ "$KK_NATIVE_SEED_PROOF" != none ]; then
  printf '%s\n' 'write-ahead log start point: 0/1000028' 'write-ahead log end point: 0/1000100'
fi
if [ "$KK_NATIVE_SEED_PROOF" = stream ]; then
  printf '%s\n' 'starting background WAL receiver'
fi
printf '%s\n' 'base backup completed'
`)
			wrapper := filepath.Join(p.root, "seed")
			write(wrapper, encryptionToolScript(s, p, "pg_tde_basebackup"))
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			preserved := []string{"--pgdata=" + p.pgdata, "--dbname=host=synthetic user=replication", "--checkpoint=fast"}
			if tc.compact {
				preserved[0] = "-D" + p.pgdata
				preserved[1] = "-dhost=synthetic user=replication"
			}
			args := append([]string{}, preserved...)
			args = append(args, "-X", "stream", "--wal-method=none", "--xlog-method", "stream", "-Xstream", "--xlog-method=none", "--wal-method", "stream")
			args = append(args, tc.extra...)
			// Restore a usable target after exercising arbitrary target values.
			if !tc.compact {
				args = append(args, "--pgdata="+p.pgdata)
			}
			cmd := exec.CommandContext(ctx, wrapper, args...)
			argvFile := filepath.Join(p.root, "native-args")
			cmd.Env = append(os.Environ(), "KK_NATIVE_SEED_ARGS="+argvFile, "KK_NATIVE_SEED_PROOF="+tc.proof)
			output, err := cmd.CombinedOutput()
			if (err == nil) != tc.success {
				t.Fatalf("seed success=%v want=%v: %v\n%s", err == nil, tc.success, err, output)
			}
			if raw, err := os.ReadFile(argvFile); err == nil {
				expected := append([]string{}, preserved...)
				expected = append(expected, tc.extra...)
				if !tc.compact {
					expected = append(expected, "--pgdata="+p.pgdata)
				}
				expected = append(expected, "--wal-method=fetch", "--verbose")
				if string(raw) != strings.Join(expected, "\n")+"\n" {
					t.Fatalf("native seed argv changed argument boundaries:\ngot %q\nwant %q", string(raw), expected)
				}
				if tc.rejected {
					t.Fatal("rejected encryption option reached native seed")
				}
			} else if !tc.rejected {
				t.Fatal(err)
			}
			_, receiptErr := os.Stat(filepath.Join(p.root, encryptionBootstrapReceipt))
			if tc.success && receiptErr != nil || !tc.success && !os.IsNotExist(receiptErr) {
				t.Fatalf("seed receipt disagrees with verified method: %v", receiptErr)
			}
		})
	}
}
