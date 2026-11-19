// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

//go:build native

package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"gopkg.in/yaml.v3"
)

// TestNativePatroniBootstrapSurvivesConfigPulls runs a real Patroni HA
// bootstrap (guarded initdb, post_bootstrap, then a cloned replica) while
// configuration pulls run continuously through Apply's HA sequence: initdb
// revocation, rendering, file publication, encryption replay, SIGHUP and the
// dynamic-configuration patch. One revision changes the configuration of both
// members after initdb wrote PG_VERSION and before post_bootstrap started: the
// first member publishes it inside that window, defers Patroni's reload (Patroni
// rewrites postgresql.conf in place on SIGHUP while it starts the first
// postmaster), and delivers it once post_bootstrap has started.
func TestNativePatroniBootstrapSurvivesConfigPulls(t *testing.T) {
	bin := os.Getenv("KARAKORAM_TEST_PGTDE_BIN")
	patroni := os.Getenv("KARAKORAM_TEST_PATRONI")
	etcd := os.Getenv("KARAKORAM_TEST_ETCD")
	if bin == "" || patroni == "" || etcd == "" {
		t.Skip("set KARAKORAM_TEST_PGTDE_BIN, KARAKORAM_TEST_PG_MAJOR, KARAKORAM_TEST_PATRONI and KARAKORAM_TEST_ETCD to run the native Patroni bootstrap race")
	}
	major := nativeEncryptionMajor(t, bin)
	for _, encrypted := range []bool{false, true} {
		name := "plain"
		if encrypted {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) { nativePatroniBootstrapRace(t, bin, patroni, etcd, major, encrypted) })
	}
}

func nativePatroniBootstrapRace(t *testing.T, bin, patroni, etcd string, major int, encrypted bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	// Native PostgreSQL sockets must fit Linux's 107-byte pathname limit.
	root, err := os.MkdirTemp("/tmp", "kkbr-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	ca, cert := nativeCitusTLS(t)
	hosts := []string{"127.0.0.81", "127.0.0.82"}
	scope := fmt.Sprintf("native-bootstrap-%d", time.Now().UnixNano())
	var brokerURL string
	var brokerCA []byte
	if encrypted {
		certificate, authority, err := keybroker.NewEphemeralTLS()
		if err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		broker := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: "native-bootstrap-access", Certificate: certificate}, &nativeTDEStore{records: map[string][]keybroker.Version{}}, nil)
		t.Cleanup(func() { _ = broker.Close() })
		go func() { _ = broker.Serve(ln) }()
		brokerURL, brokerCA = "https://"+ln.Addr().String(), authority
	}
	var mu sync.Mutex // guards specs while the leader's pulls change one setting
	var specs [2]pgspec.Spec
	var dirs [2]paths
	for i := range specs {
		s := testSpec()
		if encrypted {
			s = encryptedSpec()
		}
		s.Scope, s.Member, s.Topology = scope, fmt.Sprintf("member%d", i), pgspec.TopologyHA
		s.Major, s.BinDir, s.ListenHost = major, bin, hosts[i]
		s.CAPEM, s.ServerCert = ca, cert
		s.Postgres.ClientCIDRs = []string{"127.0.0.0/8"}
		s.Postgres.Synchronous = pgspec.SyncOff
		s.Postgres.Parameters = map[string]string{"shared_buffers": "32MB", "max_connections": "30"}
		s.Peers = []pgspec.Peer{{Name: "member0", Host: hosts[0], Etcd: "voter"}, {Name: "member1", Host: hosts[1]}}
		s.Etcd = &pgspec.Etcd{InitialCluster: "member0=https://" + hosts[0] + ":2380", State: "new", Token: scope}
		if i > 0 {
			s.Etcd = &pgspec.Etcd{Endpoints: []string{hosts[0] + ":2379"}}
		}
		p := dataPaths(filepath.Join(root, s.Member))
		for _, dir := range []string{p.root, p.socket, p.etcd, filepath.Join(p.root, "backup-lock"), filepath.Join(p.root, "backup-spool")} {
			if err = os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
		}
		if encrypted {
			s.Encryption.BrokerURL = brokerURL
			s.Encryption.CAFile = filepath.Join(p.root, "broker-ca.pem")
			s.Encryption.TokenFile = filepath.Join(p.root, "broker-access")
			for path, body := range map[string][]byte{s.Encryption.CAFile: brokerCA, s.Encryption.TokenFile: []byte("native-bootstrap-access")} {
				if err = os.WriteFile(path, body, 0600); err != nil {
					t.Fatal(err)
				}
			}
		}
		specs[i], dirs[i] = s, p
	}
	exists := func(path string) bool {
		_, err := os.Stat(path)
		return err == nil
	}
	exits := make(chan error, 4)
	var patronis [2]*exec.Cmd
	start := func(name, binary string, env []string, args ...string) *exec.Cmd {
		t.Helper()
		log, err := os.Create(filepath.Join(root, name+".log"))
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(binary, args...)
		cmd.Env = append([]string{"PATH=/usr/local/bin:/usr/bin:/bin"}, env...)
		cmd.Stdout, cmd.Stderr = log, log
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err = cmd.Start(); err != nil {
			log.Close()
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			err := cmd.Wait()
			done <- err
			exits <- fmt.Errorf("%s exited: %v", name, err)
		}()
		t.Cleanup(func() {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-done:
			case <-time.After(30 * time.Second):
				_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
				<-done
			}
			_ = log.Close()
			if t.Failed() {
				data, _ := os.ReadFile(log.Name())
				t.Logf("%s diagnostics:\n%s", name, data)
			}
		})
		return cmd
	}
	// A pull racing Patroni's REST startup fails and is retried in production
	// too; that is not this race. Reload Patroni only once its API answers.
	var restReady [2]atomic.Bool
	serving := func(i int) bool {
		if patronis[i] == nil {
			return false
		}
		if !restReady[i].Load() {
			err := patroniRequest(ctx, specs[i], "GET", "/patroni", nil, nil)
			var status *internalStatusError
			restReady[i].Store(err == nil || errors.As(err, &status))
		}
		return restReady[i].Load()
	}
	// pull mirrors Runner.Apply's HA path for one configuration pull. Only the
	// supervisor is substituted: files are published directly with the same
	// lock and comparison, and the running Patroni receives SIGHUP.
	type pullResult struct{ signaled, pending bool }
	runners := [2]*Runner{New(), New()} // stable role SQL, as in one agent process
	pull := func(i int) (pullResult, error) {
		var out pullResult
		mu.Lock()
		s := specs[i]
		s.Postgres = new(pgspec.Postgres)
		*s.Postgres = *specs[i].Postgres
		s.Postgres.Parameters = maps.Clone(specs[i].Postgres.Parameters)
		mu.Unlock()
		p := dirs[i]
		running := serving(i)
		renderSpec := s
		initializing, err := revokeRecordedInitDB(s, &renderSpec, p)
		if err != nil {
			return out, err
		}
		statements, err := runners[i].systemRoleSQL(s)
		if err != nil {
			return out, err
		}
		files, err := render(renderSpec, p, statements)
		if err != nil {
			return out, err
		}
		changed, err := writeNativeRenderedFiles(p, files, s.Encryption != nil)
		if err != nil {
			return out, err
		}
		if s.Encryption != nil && exists(filepath.Join(p.pgdata, "PG_VERSION")) {
			if err = initializeEncryption(ctx, s, p); err != nil {
				return out, err
			}
		}
		if !running {
			return out, nil
		}
		if err = deferPatroniReload(ctx, s, p, initializing); err != nil {
			return out, err
		}
		err = reloadPatroniConfig(changed, func() error {
			out.signaled = true
			return patronis[i].Process.Signal(syscall.SIGHUP)
		}, func() error {
			// Record Patroni's own answer, showing which patchDynamic branch ran.
			probe := patroniRequest(ctx, s, "GET", "/config", nil, nil)
			var status *internalStatusError
			out.pending = errors.As(probe, &status) && status.status == http.StatusBadGateway
			return patchDynamic(ctx, s, p)
		})
		return out, err
	}
	// The first pull renders before any native process runs.
	for i := range specs {
		if _, err = pull(i); err != nil {
			t.Fatal(err)
		}
	}
	ep := etcdProcess(specs[0], dirs[0])
	start("etcd", etcd, nil, ep.Args...)
	waitFor := func(name string, fn func() error) {
		t.Helper()
		var err error
		for ctx.Err() == nil {
			select {
			case exited := <-exits:
				t.Fatal(exited)
			default:
			}
			if log, _ := os.ReadFile(filepath.Join(root, "member0-patroni.log")); strings.Contains(string(log), "KeyError: 'bootstrap'") {
				t.Fatal("Patroni lost its bootstrap section before post_bootstrap: KeyError: 'bootstrap'")
			}
			if err = fn(); err == nil {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("%s: %v (deadline %v)", name, err, ctx.Err())
	}
	waitFor("DCS quorum", func() error { return etcdRequest(ctx, specs[0], "/v3/kv/range", map[string]any{"key": "a2s="}, nil) })

	type observation struct {
		attempt, pgVersion, initialized, configured time.Time
	}
	var timeline observation
	var reloadsInWindow, deferredInWindow, reloadsAfterWindow, pendingPatches int
	var failures []error
	stop := make(chan struct{})
	var loops sync.WaitGroup
	// Stop pulls before cleanups stop processes and remove their directories.
	defer func() {
		cancel()
		loops.Wait()
	}()
	loop := func(i int) {
		defer loops.Done()
		changedSetting := false
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			default:
			}
			p := dirs[i]
			window := func() bool {
				return exists(filepath.Join(p.pgdata, "PG_VERSION")) && !exists(filepath.Join(p.root, "initialized.json"))
			}
			if i == 0 && !changedSetting && window() {
				// The control plane sends one revision to every member; a change
				// during the window makes the first member publish files inside it.
				mu.Lock()
				for j := range specs {
					specs[j].Postgres.Parameters = maps.Clone(specs[j].Postgres.Parameters)
					specs[j].Postgres.Parameters["work_mem"] = "8MB"
				}
				mu.Unlock()
				changedSetting = true
			}
			result, err := pull(i)
			var retry *agent.RetryableApplyError
			mu.Lock()
			switch {
			case errors.Is(err, errPatroniReloadDeferred):
				if i == 0 && changedSetting {
					deferredInWindow++
				}
			case errors.As(err, &retry):
			case err != nil:
				failures = append(failures, fmt.Errorf("member%d pull: %w", i, err))
			}
			if i == 0 && result.signaled {
				if window() {
					// SIGHUP was delivered before post_bootstrap published its receipt.
					reloadsInWindow++
				} else if changedSetting && exists(filepath.Join(p.root, "initialized.json")) {
					reloadsAfterWindow++
				}
			}
			if err == nil && result.pending {
				// Patroni answered 502 and patchDynamic treated it as pending.
				pendingPatches++
			}
			mu.Unlock()
			time.Sleep(20 * time.Millisecond)
		}
	}
	observe := func() {
		defer loops.Done()
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			default:
			}
			now := time.Now()
			for _, mark := range []struct {
				at   *time.Time
				done bool
			}{
				{&timeline.attempt, exists(filepath.Join(dirs[0].root, "initdb-attempt.json"))},
				{&timeline.pgVersion, exists(filepath.Join(dirs[0].pgdata, "PG_VERSION"))},
				{&timeline.initialized, exists(filepath.Join(dirs[0].root, "initialized.json"))},
			} {
				if mark.done && mark.at.IsZero() {
					*mark.at = now
				}
			}
			if timeline.configured.IsZero() && !timeline.initialized.IsZero() {
				if uninitialized, err := dcsUninitialized(ctx, specs[0]); err == nil && !uninitialized {
					timeline.configured = time.Now()
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	loops.Add(1)
	go observe()
	for i := range specs {
		process := patroniProcess(dirs[i])
		env, err := processCipherEnv(specs[i])
		if err != nil {
			t.Fatal(err)
		}
		patronis[i] = start(specs[i].Member+"-patroni", patroni, append(process.Env, env...), process.Args...)
		index := i
		t.Cleanup(func() {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer stopCancel()
			_ = exec.CommandContext(stopCtx, filepath.Join(bin, "pg_ctl"), "-D", dirs[index].pgdata, "-m", "immediate", "stop").Run()
		})
		loops.Add(1)
		go loop(i)
		if i == 0 {
			// member0 owns the initialization race; member1 then clones.
			waitFor("member0 initialization attempt", func() error {
				if !exists(filepath.Join(dirs[0].root, "initdb-attempt.json")) {
					return errors.New("member0 has not started initdb")
				}
				return nil
			})
		}
	}
	waitFor("leader with replica", func() error {
		var config map[string]any
		if err := patroniRequest(ctx, specs[0], "GET", "/config", nil, &config); err != nil {
			return err
		}
		c, err := localConnect(ctx, specs[0], dirs[0])
		if err != nil {
			return err
		}
		defer c.Close(ctx)
		var streaming, roles int
		if err = c.QueryRow(ctx, "SELECT (SELECT count(*) FROM pg_stat_replication WHERE state='streaming'), (SELECT count(*) FROM pg_roles WHERE rolname IN ('kk_monitor','kk_replicator','kk_rewind'))").Scan(&streaming, &roles); err != nil {
			return err
		}
		if streaming != 1 || roles != 3 {
			return fmt.Errorf("streaming replicas=%d system roles=%d", streaming, roles)
		}
		return nil
	})
	close(stop)
	loops.Wait()
	if len(failures) > 0 {
		t.Fatalf("configuration pulls failed during bootstrap: %v", errors.Join(failures...))
	}
	if reloadsInWindow != 0 {
		t.Fatalf("%d configuration reloads reached Patroni between initdb and post_bootstrap", reloadsInWindow)
	}
	if deferredInWindow == 0 {
		t.Fatal("no pull deferred Patroni's reload between initdb and post_bootstrap")
	}
	if reloadsAfterWindow == 0 {
		t.Fatal("the deferred configuration reload never reached Patroni after post_bootstrap started")
	}
	if pendingPatches == 0 {
		t.Fatal("no pull treated Patroni's missing cluster configuration (HTTP 502) as pending")
	}
	if exists(filepath.Join(dirs[1].root, "initdb-attempt.json")) {
		t.Fatal("replica ran initdb instead of cloning")
	}
	t.Logf("member0 timeline: initdb-attempt->PG_VERSION %v, PG_VERSION->post_bootstrap receipt %v (bootstrap window), receipt->DCS config %v; deferred reloads in window=%d, reloads after=%d, pending patches=%d",
		timeline.pgVersion.Sub(timeline.attempt), timeline.initialized.Sub(timeline.pgVersion), timeline.configured.Sub(timeline.initialized), deferredInWindow, reloadsAfterWindow, pendingPatches)
	// Once initialized, the next pull revokes first initialization on both
	// members and patches the DCS with the setting changed during the window.
	for i := range specs {
		if _, err = pull(i); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join(dirs[i].root, "patroni.yml"))
		if err != nil {
			t.Fatal(err)
		}
		var rendered map[string]any
		if err = yaml.Unmarshal(raw, &rendered); err != nil {
			t.Fatal(err)
		}
		if _, ok := rendered["bootstrap"]; ok || !exists(filepath.Join(dirs[i].root, "initialized.json")) {
			t.Fatalf("member%d kept first-initialization authorization after initialization", i)
		}
	}
	var dynamic map[string]any
	if err = patroniRequest(ctx, specs[0], "GET", "/config", nil, &dynamic); err != nil {
		t.Fatal(err)
	}
	if parameters, _ := dynamic["postgresql"].(map[string]any)["parameters"].(map[string]any); parameters["work_mem"] != "8MB" {
		t.Fatalf("pending dynamic configuration was not patched after initialization: %v", parameters)
	}
}

// writeNativeRenderedFiles is writeRenderedPostgresFiles without a supervised
// agent node: the same lock, comparison, modes and obsolete-receipt cleanup.
func writeNativeRenderedFiles(p paths, files []renderedFile, encrypted bool) ([]string, error) {
	if _, err := os.Stat(filepath.Join(p.root, encryptionBootstrapPending)); err == nil {
		encrypted = true
	}
	if encrypted {
		unlock, err := lockEncryptionBootstrap(p)
		if err != nil {
			return nil, err
		}
		defer unlock()
	}
	changed := []string{}
	for _, f := range files {
		mode := os.FileMode(0600)
		if f.executable {
			mode = 0700
		}
		path := filepath.Join(p.root, f.name)
		if unchangedFile(path, f.content, mode) {
			continue
		}
		if err := os.WriteFile(path+".tmp", []byte(f.content), mode); err != nil {
			return nil, err
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			return nil, err
		}
		changed = append(changed, f.name)
		if f.name == "bootstrap-encryption.sh" || f.name == "encryption-bootstrap.sql" || f.name == "postgresql.conf" {
			for _, name := range encryptionBootstrapObsoleteFiles {
				if err := os.Remove(filepath.Join(p.root, name)); err != nil && !os.IsNotExist(err) {
					return nil, err
				}
			}
		}
	}
	return changed, nil
}
