//go:build integration

// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	mysqldriver "github.com/go-sql-driver/mysql"
)

func TestNativeEncryptedGroupRotation(t *testing.T)  { nativeEncryptedRotation(t, false) }
func TestNativeEncryptedGaleraRotation(t *testing.T) { nativeEncryptedRotation(t, true) }

func nativeEncryptedRotation(t *testing.T, galera bool) {
	bin := os.Getenv("KARAKORAM_MYSQL_BIN_DIR")
	if bin == "" {
		t.Skip("set KARAKORAM_MYSQL_BIN_DIR for native encrypted rotation")
	}
	runTimeout, memberTimeout := 7*time.Minute, 90*time.Second
	if galera {
		// Match waitLocal in initialize.go: encrypted SST includes backup and
		// prepare, plus the upstream SST script's host-process listener scan.
		runTimeout, memberTimeout = 18*time.Minute, 3*time.Minute
	}
	ctx, cancel := context.WithTimeout(t.Context(), runTimeout)
	defer cancel()
	root := nativeTestDir(t)
	cert, ca, err := keybroker.NewEphemeralTLS()
	if err != nil {
		t.Fatal(err)
	}
	store := newRotationNativeStore(t, root)
	caFile := filepath.Join(root, "broker-ca.pem")
	if err = os.WriteFile(caFile, ca, 0600); err != nil {
		t.Fatal(err)
	}
	sqlCA, sqlCert, sqlKey := nativeGroupTLS(t)
	type node struct {
		s           myspec.Spec
		db          *sql.DB
		agent       *sql.DB
		broker      *keybroker.Broker
		brokerDone  chan error
		brokerAddr  string
		keys        *rotationNativeStore
		uuid        string
		cmd         *exec.Cmd
		done        chan error
		config, dir string
	}
	nodes := make([]*node, 3)
	ports, gports, iports := make([]int, 3), make([]int, 3), make([]int, 3)
	for i := range ports {
		ports[i] = nativeTestPort(t)
		gports[i] = nativeTestPort(t)
		iports[i] = nativeTestPort(t)
	}
	seeds := make([]string, 3)
	for i := range seeds {
		p := ports[i]
		if galera {
			p = gports[i]
		}
		seeds[i] = fmt.Sprintf("127.0.0.1:%d", p)
	}
	execSQL := func(db *sql.DB, q string) {
		t.Helper()
		if _, e := db.ExecContext(ctx, q); e != nil {
			t.Fatalf("%s: %v", q, e)
		}
	}
	startBroker := func(n *node) {
		t.Helper()
		ln, e := net.Listen("tcp", n.brokerAddr)
		if e != nil {
			t.Fatal(e)
		}
		n.brokerAddr = ln.Addr().String()
		n.keys = store.member()
		n.broker = keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: "native-rotation", Certificate: cert}, n.keys, nil)
		n.brokerDone = make(chan error, 1)
		go func() { n.brokerDone <- n.broker.Serve(ln) }()
	}
	for i := range nodes {
		dir := filepath.Join(root, fmt.Sprintf("n%d", i))
		server := filepath.Join(dir, "server")
		if err = os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if t.Failed() {
				log, _ := os.ReadFile(filepath.Join(dir, "error.log"))
				t.Logf("member %d server log:\n%s", i, log)
			}
		})
		if out, e := exec.CommandContext(ctx, "cp", "-al", filepath.Dir(bin)+"/.", server).CombinedOutput(); e != nil {
			t.Fatalf("copy: %v %s", e, out)
		}
		s := myspec.Spec{Encrypted: true, Role: myspec.RoleData, ServerDir: server}
		if galera {
			s.Galera = &myspec.Galera{}
		} else {
			s.GroupReplication = &myspec.GroupReplication{}
		}
		n := &node{s: s, dir: dir, brokerAddr: "127.0.0.1:0"}
		nodes[i] = n
		startBroker(n)
		t.Cleanup(func() { n.broker.Close(); <-n.brokerDone })
		if err = writeKeyringConfig(s, "https://"+n.brokerAddr, caFile, "native-rotation"); err != nil {
			t.Fatal(err)
		}
		for name, text := range map[string]string{"ca.pem": sqlCA, "cert.pem": sqlCert, "key.pem": sqlKey} {
			if err = os.WriteFile(filepath.Join(dir, name), []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
		}
		cfg := fmt.Sprintf("[mysqld]\nbasedir=%s\ndatadir=%s\nsocket=%s\npid-file=%s\nlog-error=%s\nbind-address=127.0.0.1\nreport-host=127.0.0.1\nport=%d\nserver-id=%d\nmysqlx=OFF\ninnodb-buffer-pool-size=64M\ninnodb-redo-log-capacity=64M\nmax-connections=40\ngtid-mode=ON\nenforce-gtid-consistency=ON\nbinlog-format=ROW\nlog-bin=binlog\nlog-replica-updates=ON\nrelay-log=relay\nssl-ca=%s/ca.pem\nssl-cert=%s/cert.pem\nssl-key=%s/key.pem\n", server, filepath.Join(dir, "data"), filepath.Join(dir, "mysql.sock"), filepath.Join(dir, "mysql.pid"), filepath.Join(dir, "error.log"), ports[i], i+1, dir, dir, dir)
		for _, option := range encryptedServerOptions {
			cfg += option + "=ON\n"
		}
		if galera {
			cfg += fmt.Sprintf("wsrep_provider=%s/lib/libgalera_smm.so\nwsrep_cluster_name=rotation\nwsrep_cluster_address=gcomm://%s\nwsrep_node_address=127.0.0.1:%d\nwsrep_node_name=n%d\nwsrep_sst_method=xtrabackup-v2\nwsrep_sst_receive_address=127.0.0.1:%d\npxc_encrypt_cluster_traffic=ON\nwsrep_provider_options=\"base_port=%d;ist.recv_addr=127.0.0.1:%d;gcache.size=16M;gcache.encryption=yes;allocator.disk_pages_encryption=yes\"\n[sst]\ntransferfmt=socat\nencrypt=4\nssl-ca=%s/ca.pem\nssl-cert=%s/cert.pem\nssl-key=%s/key.pem\n", server, strings.Join(seeds, ","), gports[i], i, nativeTestPort(t), gports[i], iports[i], dir, dir, dir)
			cfg += "sst-initial-timeout=180\n"
		} else {
			cfg += fmt.Sprintf("plugin-load-add=group_replication.so\ngroup_replication_group_name=aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee\ngroup_replication_start_on_boot=OFF\ngroup_replication_communication_stack=MYSQL\ngroup_replication_local_address=127.0.0.1:%d\ngroup_replication_group_seeds=%s\ngroup_replication_ssl_mode=REQUIRED\ngroup_replication_recovery_use_ssl=ON\ngroup_replication_recovery_ssl_ca=%s/ca.pem\ngroup_replication_recovery_ssl_cert=%s/cert.pem\ngroup_replication_recovery_ssl_key=%s/key.pem\n", ports[i], strings.Join(seeds, ","), dir, dir, dir)
			cfg = strings.ReplaceAll(cfg, "\ngroup_replication_", "\nloose-group_replication_")
		}
		config := filepath.Join(dir, "my.cnf")
		if err = os.WriteFile(config, []byte(cfg), 0600); err != nil {
			t.Fatal(err)
		}
		init := exec.CommandContext(ctx, filepath.Join(server, "bin/mysqld"), "--defaults-file="+config, "--initialize-insecure")
		init.Env = nativeEnv()
		if out, e := init.CombinedOutput(); e != nil {
			log, _ := os.ReadFile(filepath.Join(dir, "error.log"))
			t.Fatalf("initialize: %v %s %s", e, out, log)
		}
		n.config = config
		args := []string{"--defaults-file=" + config}
		if galera && i == 0 {
			args = append(args, "--wsrep-new-cluster")
		}
		n.cmd = exec.CommandContext(ctx, filepath.Join(server, "bin/mysqld"), args...)
		n.cmd.Env = append(nativeEnv(), "PATH="+filepath.Join(server, "bin")+":/usr/bin:/bin")
		if err = n.cmd.Start(); err != nil {
			t.Fatal(err)
		}
		n.done = make(chan error, 1)
		go func() { n.done <- n.cmd.Wait() }()
		driverCfg := mysqldriver.NewConfig()
		driverCfg.User = "root"
		driverCfg.Net = "unix"
		driverCfg.Addr = filepath.Join(dir, "mysql.sock")
		driverCfg.Timeout = time.Second
		n.db, err = sql.Open("mysql", driverCfg.FormatDSN())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			n.db.Close()
			n.cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-n.done:
			case <-time.After(15 * time.Second):
				n.cmd.Process.Kill()
				<-n.done
			}
		})
		nativeGroupPoll(t, memberTimeout, "encrypted member startup", func() bool {
			if n.db.PingContext(ctx) == nil {
				return true
			}
			select {
			case e := <-n.done:
				n.done <- e
				log, _ := os.ReadFile(filepath.Join(dir, "error.log"))
				t.Fatalf("mysqld exited: %v %s", e, log)
			default:
			}
			return false
		})
		// Provision exactly the grants rendered for the production local agent.
		// Suppress replication so every member gets its own local account.
		conn, e := n.db.Conn(ctx)
		if e != nil {
			t.Fatal(e)
		}
		provision := []string{"SET SESSION sql_log_bin=OFF"}
		if galera {
			provision = append(provision, "SET SESSION wsrep_on=OFF")
		}
		provision = append(provision,
			"CREATE USER IF NOT EXISTS 'kk_agent'@'localhost' IDENTIFIED BY 'native-agent-password'",
			"GRANT ALL PRIVILEGES ON *.* TO 'kk_agent'@'localhost' WITH GRANT OPTION",
			"GRANT SYSTEM_USER,SYSTEM_VARIABLES_ADMIN,CONNECTION_ADMIN,BACKUP_ADMIN,CLONE_ADMIN,GROUP_REPLICATION_ADMIN,REPLICATION_SLAVE_ADMIN ON *.* TO 'kk_agent'@'localhost' WITH GRANT OPTION")
		if galera {
			provision = append(provision, "SET SESSION wsrep_on=ON")
		}
		provision = append(provision, "SET SESSION sql_log_bin=ON")
		for _, q := range provision {
			if _, e = conn.ExecContext(ctx, q); e != nil {
				t.Fatalf("provision agent: %v", e)
			}
		}
		conn.Close()
		driverCfg.User, driverCfg.Passwd = "kk_agent", "native-agent-password"
		n.agent, err = sql.Open("mysql", driverCfg.FormatDSN())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { n.agent.Close() })
		var account string
		if err = n.agent.QueryRowContext(ctx, "SELECT CURRENT_USER(), @@server_uuid").Scan(&account, &n.uuid); err != nil || account != "kk_agent@localhost" {
			t.Fatalf("production rotation account: %q %v", account, err)
		}
		if !galera {
			conn, e := n.db.Conn(ctx)
			if e != nil {
				t.Fatal(e)
			}
			for _, q := range []string{"SET SESSION sql_log_bin=OFF", "CREATE USER 'rotation'@'%' IDENTIFIED BY 'native-rotation-password' REQUIRE SSL", "GRANT REPLICATION SLAVE, CONNECTION_ADMIN, GROUP_REPLICATION_STREAM ON *.* TO 'rotation'@'%'", "SET SESSION sql_log_bin=ON", "CHANGE REPLICATION SOURCE TO SOURCE_USER='rotation', SOURCE_PASSWORD='native-rotation-password' FOR CHANNEL 'group_replication_recovery'"} {
				if _, e = conn.ExecContext(ctx, q); e != nil {
					t.Fatalf("provision: %v", e)
				}
			}
			conn.Close()
			if i == 0 {
				execSQL(n.db, "SET GLOBAL group_replication_bootstrap_group=ON")
			}
			execSQL(n.db, "START GROUP_REPLICATION")
			if i == 0 {
				execSQL(n.db, "SET GLOBAL group_replication_bootstrap_group=OFF")
			}
		}
	}
	healthy := func() bool {
		for _, n := range nodes {
			if galera {
				st, e := galeraStatusDB(ctx, n.db)
				if e != nil || !st.Eligible() || st.ClusterSize != 3 {
					return false
				}
			} else {
				var count int
				if n.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM performance_schema.replication_group_members WHERE MEMBER_STATE='ONLINE'").Scan(&count) != nil || count != 3 {
					return false
				}
			}
		}
		return true
	}
	nativeGroupPoll(t, 60*time.Second, "three healthy encrypted members", healthy)
	execSQL(nodes[0].db, "CREATE DATABASE rotation")
	execSQL(nodes[0].db, "CREATE TABLE rotation.rows(id INT PRIMARY KEY, value VARCHAR(64))")
	execSQL(nodes[0].db, "INSERT INTO rotation.rows VALUES(1,'encrypted-rotation-marker')")
	// Prove the original GR failure without changing the production algorithm.
	if !galera {
		if _, e := nodes[1].agent.ExecContext(ctx, "ALTER INSTANCE ROTATE INNODB MASTER KEY"); e == nil || !strings.Contains(e.Error(), "1290") {
			t.Fatalf("expected original secondary failure 1290, got %v", e)
		} else {
			t.Logf("unfixed secondary InnoDB rotation: %v", e)
		}
	}
	cacheKeyID := func(n *node) int {
		t.Helper()
		file, err := os.Open(filepath.Join(n.dir, "data", "galera.cache"))
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		header, err := io.ReadAll(io.LimitReader(file, 4096))
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range bytes.Split(header, []byte("\n")) {
			if value, ok := strings.CutPrefix(string(line), "enc_mk_id: "); ok {
				id, err := strconv.Atoi(strings.TrimSpace(value))
				if err != nil {
					t.Fatal(err)
				}
				return id
			}
		}
		t.Fatal("encrypted GCache master-key identifier missing from preamble")
		return 0
	}
	initialPrimaryKeys := nodes[0].keys.innodbWrites()
	for range 2 {
		var barrier string
		for i, n := range nodes {
			var before bool
			if !galera {
				if e := n.db.QueryRowContext(ctx, "SELECT @@GLOBAL.super_read_only").Scan(&before); e != nil {
					t.Fatal(e)
				}
			}
			var cacheBefore [3]int
			if galera {
				for j, peer := range nodes {
					cacheBefore[j] = cacheKeyID(peer)
				}
			}
			var rotationErr error
			if os.Getenv("KARAKORAM_TEST_UNSCOPED_ROTATION") == "1" {
				// Regression proof: reproduce the former pooled, replicated SQL.
				for _, query := range encryptionRotationStatements(n.s) {
					if _, rotationErr = n.agent.ExecContext(ctx, query); rotationErr != nil {
						break
					}
				}
			} else {
				request := myspec.EncryptionRotationRequest{}
				if !galera {
					request.ExpectedServerUUID = n.uuid
					request.RotateInnoDB = i == 0
				}
				var response myspec.EncryptionRotationResponse
				response, rotationErr = rotateEncryptionKeys(ctx, n.agent, n.s, request)
				if !galera && rotationErr == nil {
					if response.ServerUUID != n.uuid || response.InnoDBRotated != (i == 0) {
						t.Fatalf("member %d did not acknowledge designated rotation: %+v", i, response)
					}
					if i == 0 {
						barrier = response.GTIDExecuted
						if barrier == "" {
							t.Fatal("primary rotation omitted GTID barrier")
						}
					}
				}
			}
			if os.Getenv("KARAKORAM_TEST_UNSCOPED_ROTATION") == "1" && galera {
				for j, peer := range nodes {
					status, err := galeraStatusDB(ctx, peer.db)
					t.Logf("unscoped member %d: size=%d cluster=%s state=%s ready=%t connected=%t err=%v", j, status.ClusterSize, status.ClusterStatus, status.LocalStateComment, status.Ready, status.Connected, err)
				}
			}
			if rotationErr != nil {
				t.Fatalf("member %d rotation: %v", i, rotationErr)
			}
			if !galera {
				var after bool
				if e := n.db.QueryRowContext(ctx, "SELECT @@GLOBAL.super_read_only").Scan(&after); e != nil || after != before {
					t.Fatal("secondary fence changed", e)
				}
			}
			if galera {
				var enabled bool
				if e := n.agent.QueryRowContext(ctx, "SELECT @@SESSION.wsrep_on").Scan(&enabled); e != nil || !enabled {
					t.Fatal("wsrep session not restored", e)
				}
			}
			if galera {
				for j, peer := range nodes {
					want := cacheBefore[j]
					if j == i {
						want++
					}
					if got := cacheKeyID(peer); got != want {
						t.Fatalf("local GCACHE rotation on member %d changed member %d key ID from %d to %d, want %d", i, j, cacheBefore[j], got, want)
					}
				}
				t.Logf("member %d GCACHE master-key rotation is local with wsrep_on=OFF", i)
			}
		}
		if !galera && os.Getenv("KARAKORAM_TEST_UNSCOPED_ROTATION") != "1" {
			for i, n := range nodes {
				if _, err := rotateEncryptionKeys(ctx, n.agent, n.s, myspec.EncryptionRotationRequest{ExpectedServerUUID: n.uuid, BarrierGTID: barrier}); err != nil {
					t.Fatalf("member %d apply primary rotation barrier: %v", i, err)
				}
			}
		}
		nativeGroupPoll(t, 20*time.Second, "healthy membership after rotation", healthy)
	}
	rotatedPrimaryKeys := nodes[0].keys.innodbWrites()
	for path := range initialPrimaryKeys {
		delete(rotatedPrimaryKeys, path)
	}
	if len(rotatedPrimaryKeys) != 2 {
		t.Fatalf("primary broker persisted %d new InnoDB keys, want two", len(rotatedPrimaryKeys))
	}
	for i, n := range nodes {
		execSQL(nodes[0].db, fmt.Sprintf("INSERT INTO rotation.rows VALUES(%d,'after-rotation')", i+2))
		var count int
		nativeGroupPoll(t, 10*time.Second, "read encrypted rows", func() bool {
			return n.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM rotation.rows").Scan(&count) == nil && count == i+2
		})
		execSQL(n.db, "FLUSH BINARY LOGS")
	}
	for _, n := range []*node{nodes[1], nodes[2], nodes[0]} {
		execSQL(n.db, "SET GLOBAL innodb_fast_shutdown=0")
		if err := n.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-n.done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		// Restart the broker as well as mysqld: neither may reuse cached keys.
		n.broker.Close()
		<-n.brokerDone
		startBroker(n)
		n.cmd = exec.CommandContext(ctx, filepath.Join(n.s.ServerDir, "bin/mysqld"), "--defaults-file="+n.config)
		n.cmd.Env = append(nativeEnv(), "PATH="+filepath.Join(n.s.ServerDir, "bin")+":/usr/bin:/bin")
		n.done = make(chan error, 1)
		if err := n.cmd.Start(); err != nil {
			t.Fatal(err)
		}
		go func() { n.done <- n.cmd.Wait() }()
		nativeGroupPoll(t, memberTimeout, "encrypted member restart", func() bool { return n.db.PingContext(ctx) == nil })
		if !galera {
			execSQL(n.db, "START GROUP_REPLICATION")
		}
		nativeGroupPoll(t, 60*time.Second, "healthy membership after encrypted restart", healthy)
		var count int
		if err := n.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM rotation.rows").Scan(&count); err != nil || count != 4 {
			t.Fatalf("encrypted member lost rows after restart: count=%d err=%v", count, err)
		}
		var marker, encryptedTable string
		if err := n.db.QueryRowContext(ctx, "SELECT value FROM rotation.rows WHERE id=1").Scan(&marker); err != nil || marker != "encrypted-rotation-marker" {
			t.Fatalf("encrypted member lost row content after restart: %v", err)
		}
		if err := n.db.QueryRowContext(ctx, "SELECT ENCRYPTION FROM INFORMATION_SCHEMA.INNODB_TABLESPACES WHERE NAME='rotation/rows'").Scan(&encryptedTable); err != nil || encryptedTable != "Y" {
			t.Fatalf("native rotation table is not encrypted: encryption=%s err=%v", encryptedTable, err)
		}
		if !galera && n != nodes[0] {
			if !n.keys.fetchedAny(rotatedPrimaryKeys) {
				t.Fatal("secondary cold broker did not fetch a new primary-created InnoDB key from durable storage")
			}
			t.Logf("restarted %s: cold independent broker decrypted a new primary-created InnoDB key from shared durable ciphertext storage", filepath.Base(n.dir))
		}
		logs, err := n.db.QueryContext(ctx, "SHOW BINARY LOGS")
		if err != nil {
			t.Fatal(err)
		}
		var files []string
		for logs.Next() {
			var file, encrypted string
			var size int64
			if err := logs.Scan(&file, &size, &encrypted); err != nil {
				t.Fatal(err)
			}
			if encrypted != "Yes" {
				t.Fatalf("member binlog %s is not encrypted", file)
			}
			files = append(files, file)
		}
		if err := logs.Err(); err != nil {
			t.Fatal(err)
		}
		logs.Close()
		if len(files) < 2 {
			t.Fatal("rotation did not retain historical encrypted binlogs")
		}
		innodbEvents, binlogEvents := 0, 0
		for _, file := range files {
			events, err := n.db.QueryContext(ctx, "SHOW BINLOG EVENTS IN "+groupQuote(file))
			if err != nil {
				t.Fatalf("read encrypted binlog %s after restart: %v", file, err)
			}
			for events.Next() {
				var logName, eventType, info string
				var pos, serverID, endPos uint64
				if err := events.Scan(&logName, &pos, &eventType, &serverID, &endPos, &info); err != nil {
					t.Fatal(err)
				}
				info = strings.ToUpper(info)
				if strings.Contains(info, "ROTATE INNODB MASTER KEY") {
					innodbEvents++
				}
				if strings.Contains(info, "ROTATE BINLOG MASTER KEY") {
					binlogEvents++
				}
			}
			if err := events.Err(); err != nil {
				t.Fatal(err)
			}
			events.Close()
		}
		if !galera && (innodbEvents == 0 || binlogEvents != 0) {
			t.Fatalf("native replication scoping: InnoDB rotation events=%d, binlog rotation events=%d", innodbEvents, binlogEvents)
		}
		if !galera {
			t.Logf("member %s binlogs contain %d replicated InnoDB rotations and no binlog master-key rotation", filepath.Base(n.dir), innodbEvents)
		}
		t.Logf("restarted %s: encrypted table readable and %d encrypted binlogs decoded", filepath.Base(n.dir), len(files))
		execSQL(n.db, "FLUSH BINARY LOGS")
	}
	t.Log("three encrypted members: two rotations as kk_agent, independent cold brokers over durable ciphertext storage, local cache/binlog keys, fences intact, all members restarted, encrypted tables and historical binlogs readable")
}
