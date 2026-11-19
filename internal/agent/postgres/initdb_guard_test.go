// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package postgres

import (
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"gopkg.in/yaml.v3"
)

func haInitDBFixture(t *testing.T, fail bool) (pgspec.Spec, paths, string) {
	t.Helper()
	p := dataPaths(filepath.Join(t.TempDir(), "volume with spaces"))
	if err := privateDir(p.root); err != nil {
		t.Fatal(err)
	}
	s := testSpec()
	s.Topology = pgspec.TopologyHA
	s.BinDir = filepath.Join(p.root, "native binaries")
	if err := privateDir(s.BinDir); err != nil {
		t.Fatal(err)
	}
	body := "#!/bin/sh\nset -eu\ntest -f " + shellQuote(filepath.Join(p.root, "initdb-attempt.json")) + "\nprintf 'called\\n' >> " + shellQuote(filepath.Join(p.root, "native-calls")) + "\nprintf '%s\\n' \"$@\" > " + shellQuote(filepath.Join(p.root, "native-args")) + "\n"
	if fail {
		body += "exit 23\n"
	} else {
		body += "mkdir -p " + shellQuote(p.pgdata) + "\nprintf '17\\n' > " + shellQuote(filepath.Join(p.pgdata, "PG_VERSION")) + "\n"
	}
	if err := os.WriteFile(filepath.Join(s.BinDir, "initdb"), []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	// A valid volume sentinel must not substitute for initialization consumption.
	if err := os.WriteFile(filepath.Join(filepath.Dir(p.root), "volume-identity.json"), []byte(`{"volumeID":"same-volume"}`), 0600); err != nil {
		t.Fatal(err)
	}
	files, err := render(s, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	var native map[string]any
	for _, file := range files {
		mode := os.FileMode(0600)
		if file.executable {
			mode = 0700
		}
		if err := os.WriteFile(filepath.Join(p.root, file.name), []byte(file.content), mode); err != nil {
			t.Fatal(err)
		}
		if file.name == "patroni.yml" {
			if err := yaml.Unmarshal([]byte(file.content), &native); err != nil {
				t.Fatal(err)
			}
		}
	}
	bootstrap := native["bootstrap"].(map[string]any)
	if _, custom := bootstrap["method"]; custom {
		t.Fatal("guard replaced Patroni's native bootstrap lifecycle")
	}
	pg := native["postgresql"].(map[string]any)
	wrapper := pg["bin_name"].(map[string]any)["initdb"].(string)
	return s, p, wrapper
}

func TestHAInitDBCachedRestartConsumesAuthorization(t *testing.T) {
	for _, scenario := range []string{"interrupted-initdb", "missing-data-before-publication", "failed-post-bootstrap"} {
		t.Run(scenario, func(t *testing.T) {
			s, p, wrapper := haInitDBFixture(t, scenario == "interrupted-initdb")
			args := []string{"-D", p.pgdata, "--username=postgres", "--pwfile=/private/password with spaces", "--data-checksums", "--encoding=UTF8", "--locale=C.UTF-8", "--auth-host=scram-sha-256", "--auth-local=scram-sha-256"}
			_, err := exec.CommandContext(t.Context(), wrapper, args...).CombinedOutput()
			if (err != nil) != (scenario == "interrupted-initdb") {
				t.Fatalf("unexpected first native initdb outcome: %v", err)
			}
			data, err := os.ReadFile(filepath.Join(p.root, "native-args"))
			if err != nil || !reflect.DeepEqual(strings.Split(strings.TrimSuffix(string(data), "\n"), "\n"), args) {
				t.Fatalf("Patroni's native initdb arguments changed: %q, %v", data, err)
			}
			data, err = os.ReadFile(filepath.Join(p.root, "initdb-attempt.json"))
			var consumed bool
			if err != nil || json.Unmarshal(data, &consumed) != nil || !consumed {
				t.Fatalf("initdb ran without its durable consumption receipt: %q, %v", data, err)
			}
			if scenario == "failed-post-bootstrap" {
				if err := os.WriteFile(filepath.Join(s.BinDir, "psql"), []byte("#!/bin/sh\nexit 23\n"), 0700); err != nil {
					t.Fatal(err)
				}
				if err := exec.CommandContext(t.Context(), filepath.Join(p.root, "bootstrap-roles.sh")).Run(); err == nil {
					t.Fatal("post_bootstrap failure fixture succeeded")
				}
				if _, err := os.Stat(filepath.Join(p.root, "initialized.json")); err != nil {
					t.Fatal("post_bootstrap did not preserve its initialization receipt", err)
				}
			}
			if scenario != "interrupted-initdb" {
				// Patroni moves failed bootstrap data aside. Do not rerender or pull
				// any configuration before restarting with the same cached YAML.
				if err := os.Rename(p.pgdata, p.pgdata+".failed"); err != nil {
					t.Fatal(err)
				}
			}
			output, err := exec.CommandContext(t.Context(), wrapper, args...).CombinedOutput()
			if err == nil || !strings.Contains(string(output), missingDataMessage) {
				t.Fatalf("cached native bootstrap did not refuse a second identity: %q, %v", output, err)
			}
			calls, err := os.ReadFile(filepath.Join(p.root, "native-calls"))
			if err != nil || string(calls) != "called\n" {
				t.Fatalf("native initdb executed more than once: %q, %v", calls, err)
			}
		})
	}
}

func TestHAInitDBGuardRequiresFreshAuthorization(t *testing.T) {
	for _, scenario := range []string{"completed", "revoked", "restore", "other-seed", "missing-bootstrap"} {
		t.Run(scenario, func(t *testing.T) {
			s, p, wrapper := haInitDBFixture(t, false)
			switch scenario {
			case "completed":
				if err := recordInitialization(p); err != nil {
					t.Fatal(err)
				}
			case "revoked":
				s.Bootstrap.AllowInitDB = false
			case "restore":
				s.Bootstrap.Method = "restore"
			case "other-seed":
				s.Bootstrap.SeedMember = "member1"
			case "missing-bootstrap":
				s.Bootstrap = nil
			}
			if err := os.WriteFile(wrapper, []byte(renderInitDBGuard(s, p)), 0700); err != nil {
				t.Fatal(err)
			}
			if output, err := exec.CommandContext(t.Context(), wrapper).CombinedOutput(); err == nil || !strings.Contains(string(output), missingDataMessage) {
				t.Fatalf("unauthorized native initdb was not refused: %q, %v", output, err)
			}
			if _, err := os.Stat(filepath.Join(p.root, "native-calls")); !os.IsNotExist(err) {
				t.Fatal("unauthorized native initdb executed", err)
			}
		})
	}
}

func TestHAInitDBGuardSerializesNativeAttempts(t *testing.T) {
	_, p, wrapper := haInitDBFixture(t, false)
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			_ = exec.CommandContext(t.Context(), wrapper).Run()
		})
	}
	workers.Wait()
	calls, err := os.ReadFile(filepath.Join(p.root, "native-calls"))
	if err != nil || string(calls) != "called\n" {
		t.Fatalf("competing bootstrap attempts created multiple identities: %q, %v", calls, err)
	}
}

// Patroni reads the bootstrap section again when it starts post_bootstrap. A
// configuration pull between initdb and post_bootstrap must keep it, while the
// consumed attempt still refuses a second initdb.
func TestHAPullKeepsBootstrapUntilPostBootstrap(t *testing.T) {
	pull := func(s pgspec.Spec, p paths) (map[string]any, string, bool) {
		t.Helper()
		renderSpec := s
		initializing, err := revokeRecordedInitDB(s, &renderSpec, p)
		if err != nil {
			t.Fatal(err)
		}
		files, err := render(renderSpec, p, nil)
		if err != nil {
			t.Fatal(err)
		}
		var config map[string]any
		guard := ""
		for _, file := range files {
			switch file.name {
			case "patroni.yml":
				if err = yaml.Unmarshal([]byte(file.content), &config); err != nil {
					t.Fatal(err)
				}
			case "bootstrap-initdb.sh":
				guard = file.content
			}
		}
		return config, guard, initializing
	}
	s, p, wrapper := haInitDBFixture(t, false)
	if output, err := exec.CommandContext(t.Context(), wrapper, "-D", p.pgdata).CombinedOutput(); err != nil {
		t.Fatalf("first native initdb: %v\n%s", err, output)
	}
	config, guard, initializing := pull(s, p)
	if bootstrap, _ := config["bootstrap"].(map[string]any); bootstrap["post_bootstrap"] == nil || !initializing {
		t.Fatal("pull removed the bootstrap section before post_bootstrap started")
	}
	if _, err := os.Stat(filepath.Join(p.root, "initialized.json")); !os.IsNotExist(err) {
		t.Fatal("PG_VERSION was recorded as completed initialization before post_bootstrap", err)
	}
	if !s.Bootstrap.AllowInitDB {
		t.Fatal("pull mutated the accepted specification")
	}
	// Patroni rewrites postgresql.conf in place on SIGHUP while its bootstrap
	// thread starts the first postmaster: this member is neither signaled nor
	// patched until post_bootstrap has started. The DCS shows whether Patroni
	// is still initializing (empty initialize key) or adopted the data
	// directory after a restart (system identifier published).
	dcs := s
	dcs.CAPEM, dcs.ServerCert = testTLS(t)
	pair, err := tls.X509KeyPair([]byte(dcs.ServerCert.CertPEM), []byte(dcs.ServerCert.KeyPEM))
	if err != nil {
		t.Fatal(err)
	}
	var sysid atomic.Pointer[string]
	sysid.Store(new(string))
	etcd := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v3/kv/range" {
			http.NotFound(w, r)
			return
		}
		encode := base64.StdEncoding.EncodeToString
		_ = json.NewEncoder(w).Encode(map[string]any{"kvs": []map[string]string{{"key": encode([]byte(dcsPrefix(dcs) + "initialize")), "value": encode([]byte(*sysid.Load()))}}})
	}))
	etcd.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	etcd.StartTLS()
	t.Cleanup(etcd.Close)
	dcs.Etcd = &pgspec.Etcd{Endpoints: []string{etcd.Listener.Addr().String()}}
	deferred := func(name string, s pgspec.Spec, initializing, want bool) {
		t.Helper()
		err := deferPatroniReload(t.Context(), s, p, initializing)
		var retry *agent.RetryableApplyError
		got := errors.As(err, &retry) && errors.Is(err, errPatroniReloadDeferred) && retry.MaxDelay > 0
		if got != want || !got && err != nil {
			t.Fatalf("%s: deferred=%v, want %v (err=%v)", name, got, want, err)
		}
	}
	deferred("inside the first initialization", dcs, initializing, true)
	adopted := "7301234567890123456"
	sysid.Store(&adopted)
	deferred("Patroni adopted the data directory after a restart", dcs, initializing, false)
	sysid.Store(new(string))
	restore := dcs
	restore.Bootstrap = &pgspec.Bootstrap{Method: "restore"}
	deferred("custom restore bootstrap", restore, false, false)
	// The retained section is inert: the published guard refuses a second initdb.
	if err := os.WriteFile(wrapper, []byte(guard), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(p.pgdata, p.pgdata+".failed"); err != nil {
		t.Fatal(err)
	}
	if output, err := exec.CommandContext(t.Context(), wrapper, "-D", p.pgdata).CombinedOutput(); err == nil || !strings.Contains(string(output), missingDataMessage) {
		t.Fatalf("retained bootstrap authorized a second initdb: %q, %v", output, err)
	}
	deferred("Patroni moved a failed attempt's data away", dcs, initializing, false)
	if err := os.Rename(p.pgdata+".failed", p.pgdata); err != nil {
		t.Fatal(err)
	}
	// post_bootstrap publishes the receipt before role SQL; later pulls revoke.
	if err := os.WriteFile(filepath.Join(s.BinDir, "psql"), []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if output, err := exec.CommandContext(t.Context(), filepath.Join(p.root, "bootstrap-roles.sh")).CombinedOutput(); err != nil {
		t.Fatalf("post_bootstrap: %v\n%s", err, output)
	}
	// An apply that rendered the authorization before post_bootstrap started
	// must not complete without the reload: its retry revokes and signals.
	deferred("post_bootstrap started during the apply", dcs, true, true)
	if config, guard2, initializing := pull(s, p); config["bootstrap"] != nil || initializing || guard2 == guard {
		t.Fatal("completed post_bootstrap kept first-initialization authorization")
	}
	deferred("after post_bootstrap started", dcs, false, false)
	// Cloned or retained data never ran this member's initdb: PG_VERSION is
	// durable initialization evidence and revokes immediately, as before.
	clone := dataPaths(t.TempDir())
	if err := privateDir(clone.root); err != nil {
		t.Fatal(err)
	}
	if err := privateDir(clone.pgdata); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(clone.pgdata, "PG_VERSION"), []byte("17\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if config, _, initializing = pull(s, clone); config["bootstrap"] != nil || initializing {
		t.Fatal("cloned data kept first-initialization authorization")
	}
	if _, err := os.Stat(filepath.Join(clone.root, "initialized.json")); err != nil {
		t.Fatal("cloned data has no durable initialization receipt", err)
	}
}
