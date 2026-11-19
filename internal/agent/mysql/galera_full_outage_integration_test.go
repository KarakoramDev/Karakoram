//go:build integration

// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

func TestNativeGaleraFullOutageRestart(t *testing.T) {
	if os.Getenv("KARAKORAM_MYSQL_BIN_DIR") == "" || os.Getenv("KK_PXC_NATIVE_CONFIG_DIR") == "" {
		t.Skip("set KARAKORAM_MYSQL_BIN_DIR and KK_PXC_NATIVE_CONFIG_DIR")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Minute)
	defer cancel()
	fixtures := nativeGaleraConfigs(t, "members.json")
	formed := nativeGaleraConfigs(t, "formed-members.json")
	dir := nativeTestDir(t)
	nodes := make([]*groupRunnerAgent, 3)
	peers, seeds := make([]myspec.Peer, 3), make([]myspec.Peer, 3)
	var ist, sst [3]int
	for i := range nodes {
		member := fixtures[i].spec.Member
		peers[i] = myspec.Peer{Name: member, Host: "127.0.0.1", Port: nativeTestPort(t)}
		seeds[i] = myspec.Peer{Name: member, Host: "127.0.0.1", Port: nativeTestPort(t)}
		ist[i], sst[i] = nativeTestPort(t), nativeTestPort(t)
	}
	for i := range nodes {
		s := fixtures[i].spec
		// The CP export pins a catalog version; this host's SST-capable build may differ.
		if build := os.Getenv("KARAKORAM_PXC_NATIVE_BUILD_VERSION"); build != "" {
			s.Version = build
		}
		s.Peers, s.Galera.Peers = peers, seeds
		s.Galera.GaleraPort, s.Galera.ISTPort, s.Galera.SSTPort = seeds[i].Port, ist[i], sst[i]
		nodes[i] = startNativeGaleraAgent(t, ctx, fixtures[i], s, dir)
	}
	await := func(size int, active ...int) {
		nativeGroupPoll(t, 3*time.Minute, fmt.Sprintf("%d Primary/Synced outage-test members", size), func() bool {
			for _, i := range active {
				var status myspec.GaleraStatusResponse
				if nodes[i].client.Engine(ctx, "mysql", myspec.ActionGaleraStatus, struct{}{}, &status) != nil || !status.Eligible() || status.ClusterSize != size {
					return false
				}
			}
			return true
		})
	}
	await(3, 0, 1, 2)
	for _, a := range nodes {
		matched := false
		for _, f := range formed {
			if f.spec.Member == a.spec.Member {
				a.spec = nativeGaleraLocalConfig(f.spec, a.spec)
				if build := os.Getenv("KARAKORAM_PXC_NATIVE_BUILD_VERSION"); build != "" {
					a.spec.Version = build
				}
				a.publish(ctx, []string{"mysqld"})
				matched = true
				break
			}
		}
		if !matched {
			t.Fatalf("missing formed config for %s", a.spec.Member)
		}
	}
	db, err := nodes[0].runner.LocalAccessDB(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		"CREATE DATABASE galera_outage",
		"CREATE TABLE galera_outage.writes(id INT PRIMARY KEY,payload VARCHAR(64) NOT NULL) ENGINE=InnoDB",
		"INSERT INTO galera_outage.writes VALUES(1,'before-outage'),(2,'retained-row'),(3,'known-row')",
	} {
		if err := nativeGaleraExec(ctx, db, query); err != nil {
			t.Fatal(err)
		}
	}
	rows := func() {
		nativeGroupPoll(t, 90*time.Second, "all outage rows intact", func() bool {
			for _, a := range nodes {
				db, err := a.runner.LocalAccessDB(ctx)
				if err != nil {
					return false
				}
				var count int
				if db.QueryRowContext(ctx, "SELECT COUNT(*) FROM galera_outage.writes WHERE (id=1 AND payload='before-outage') OR (id=2 AND payload='retained-row') OR (id=3 AND payload='known-row')").Scan(&count) != nil || count != 3 {
					return false
				}
			}
			return true
		})
	}
	rows()
	restart := func(i int, suffix string) {
		old := nodes[i]
		// Preserve the cached revision and all durable state. Only the agent
		// process/Runner and its outside-volume log are new.
		fixture := fixtures[i]
		old.mu.Lock()
		fixture.config = old.config
		old.mu.Unlock()
		nodes[i] = startNativeGaleraAgentLog(t, ctx, fixture, old.spec, dir, suffix)
	}
	release := func(i int, phase string) {
		if err := nodes[i].client.Process(ctx, agentapi.ProcessAction{Process: "mysqld", Action: "start", RequestID: fmt.Sprintf("outage-%s-%d", phase, i)}); err != nil {
			t.Fatalf("%s explicit start: %v", nodes[i].spec.Member, err)
		}
	}
	assertHeld := func(active []int, window time.Duration) {
		baseline := make(map[int]int)
		for end := time.Now().Add(window); ; {
			for _, i := range active {
				status, err := nodes[i].client.Status(ctx)
				process := status.Processes["mysqld"]
				if err != nil || process.PID != 0 {
					t.Fatalf("%s cold restart launched mysqld: pid=%d err=%v", nodes[i].spec.Member, process.PID, err)
				}
				if restarts, ok := baseline[i]; ok && process.Restarts != restarts {
					t.Fatalf("%s cold restart retried mysqld", nodes[i].spec.Member)
				}
				baseline[i] = process.Restarts
				p := dataPaths(filepath.Join(dir, nodes[i].spec.Member))
				if hold, err := readGaleraStartHold(p); err != nil || hold == nil {
					t.Fatalf("%s missing restart hold: %v", nodes[i].spec.Member, err)
				}
				// Restarts counts failed relaunches, but a first launch would
				// already leave this separate launcher-owned receipt.
				if _, err := os.Stat(filepath.Join(p.root, galeraUnsyncedMarker)); !os.IsNotExist(err) {
					t.Fatalf("%s held member entered its launcher: %v", nodes[i].spec.Member, err)
				}
			}
			if !time.Now().Before(end) {
				break
			}
			time.Sleep(time.Second)
		}
	}

	phase := time.Now()
	nodes[2].close()
	await(2, 0, 1)
	restart(2, "-single-restart")
	assertHeld([]int{2}, 5*time.Second)
	await(2, 0, 1)
	errorLog := filepath.Join(dataPaths(filepath.Join(dir, nodes[2].spec.Member)).root, "mysql-error.log")
	before, err := os.Stat(errorLog)
	if err != nil {
		t.Fatal(err)
	}
	// Advance the surviving Primary so the explicitly admitted member must IST.
	db, err = nodes[0].runner.LocalAccessDB(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := nativeGaleraExec(ctx, db, "INSERT INTO galera_outage.writes VALUES(4,'single-restart-ist')"); err != nil {
		t.Fatal(err)
	}
	admitted := time.Now()
	release(2, "single")
	await(3, 0, 1, 2)
	t.Logf("single whole-member restart: release to Synced=%s total=%s", time.Since(admitted), time.Since(phase))
	raw, err := os.ReadFile(errorLog)
	if err != nil || int64(len(raw)) < before.Size() || !containsCompletedIST(raw[before.Size():]) {
		t.Fatalf("single restart lacks completed nonempty IST evidence: %v", err)
	}
	rows()

	phase = time.Now()
	var stopped sync.WaitGroup
	for _, a := range nodes {
		stopped.Add(1)
		go func(a *groupRunnerAgent) { defer stopped.Done(); a.close() }(a)
	}
	stopped.Wait()
	// No offline intent, control file or other volume write precedes restart.
	for i := range nodes {
		restart(i, "-full-restart")
	}
	assertHeld([]int{0, 1, 2}, 60*time.Second)
	t.Logf("full whole-member restart held without launches for stable window: %s", time.Since(phase))
	for _, a := range nodes {
		a.publish(ctx, []string{})
	}
	recovered := make([]myspec.WSRepRecoverResponse, 3)
	best := 0
	for i, a := range nodes {
		a.action(ctx, myspec.ActionWSRepRecover, struct{}{}, &recovered[i])
		if !recovered[i].Stopped || recovered[i].UUID == "" || recovered[i].Seqno < 0 || i > 0 && recovered[i].UUID != recovered[0].UUID {
			t.Fatal("stopped recovery lacks a common valid Galera history")
		}
		if recovered[i].Seqno > recovered[best].Seqno {
			best = i
		}
	}
	epoch := nodes[0].spec.Galera.FormationEpoch + 1
	for i, a := range nodes {
		a.spec.Galera.FormationEpoch = epoch
		a.spec.Galera.Bootstrap = i == best
		a.spec.Galera.StartPosition = ""
		if i == best {
			a.spec.Galera.StartPosition = fmt.Sprintf("%s:%d", recovered[i].UUID, recovered[i].Seqno)
		}
	}
	seed := nodes[best]
	seed.publish(ctx, []string{"mysqld"})
	request := myspec.GaleraBootstrapRequest{ClusterName: seed.spec.Galera.ClusterName, FormationEpoch: epoch, StartPosition: seed.spec.Galera.StartPosition}
	seed.action(ctx, myspec.ActionGaleraBootstrap, request, nil)
	await(1, best)
	for i, a := range nodes {
		if i != best {
			a.publish(ctx, []string{"mysqld"})
			release(i, "full")
		}
	}
	await(3, 0, 1, 2)
	rows()
	for _, a := range nodes {
		db, err := a.runner.LocalAccessDB(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var count int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM galera_outage.writes WHERE id=4 AND payload='single-restart-ist'").Scan(&count); err != nil || count != 1 {
			t.Fatalf("full recovery lost pre-outage IST row: count=%d err=%v", count, err)
		}
	}
	if err := seed.client.Engine(ctx, "mysql", myspec.ActionGaleraBootstrap, request, nil); err == nil {
		t.Fatal("consumed formation epoch bootstrap accepted")
	}
	t.Logf("full outage highest-position bootstrap and rejoin: %s", time.Since(phase))
}
