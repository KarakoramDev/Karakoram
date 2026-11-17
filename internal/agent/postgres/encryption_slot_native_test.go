// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"bytes"
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"github.com/jackc/pgx/v5"
	"gopkg.in/yaml.v3"
)

// TestNativeEncryptedSlotArchive makes the cluster-wide slot cap observable with
// real encrypted WAL, the rendered restore_command and an actual S3 repository.
// In particular, archive replay alone is NOT success: streaming must resume with
// the same permanent slot, without test-side slot replacement or a new seed.
func TestNativeEncryptedSlotArchive(t *testing.T) {
	bin := os.Getenv("KARAKORAM_TEST_PGTDE_BIN")
	backrest := os.Getenv("KARAKORAM_TEST_PGBACKREST_260_BIN")
	weed := os.Getenv("KARAKORAM_TEST_SEAWEED_BIN")
	if bin == "" || backrest == "" || weed == "" {
		t.Skip("pinned pg_tde, pgBackRest 2.60 and SeaweedFS native binaries required")
	}
	major := nativeEncryptionMajor(t, bin)
	if !filepath.IsAbs(bin) || !filepath.IsAbs(backrest) || !filepath.IsAbs(weed) {
		t.Fatal("native slot proof requires absolute pinned binary paths")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	version, err := exec.CommandContext(ctx, backrest, "version").CombinedOutput()
	if err != nil || strings.TrimSpace(string(version)) != "pgBackRest 2.60.0" {
		t.Fatalf("required pgBackRest 2.60.0: %v: %s", err, version)
	}
	dir, err := os.MkdirTemp("", "pg-slot-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	s3 := nativeRestoreS3(t, ctx, weed, filepath.Join(dir, "s3"))
	certificate, ca, err := keybroker.NewEphemeralTLS()
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	broker := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: "native-slot-access", Certificate: certificate}, &nativeTDEStore{records: map[string][]keybroker.Version{}}, nil)
	t.Cleanup(func() { _ = broker.Close() })
	go func() { _ = broker.Serve(ln) }()
	write := func(path, body string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), mode); err != nil {
			t.Fatal(err)
		}
	}
	makeSpec := func(p paths) pgspec.Spec {
		s := encryptedSpec()
		s.Major = major
		s.BinDir, s.ListenHost = bin, ""
		s.Postgres.ClientCIDRs = nil
		// Explicitly small, not the volume-relative production default.
		s.Postgres.Parameters = map[string]string{"wal_keep_size": "0", "max_wal_size": "64MB", "min_wal_size": "32MB", "max_slot_wal_keep_size": "16MB"}
		s.Encryption.BrokerURL = "https://" + ln.Addr().String()
		s.Encryption.CAFile = filepath.Join(p.root, "broker-ca.pem")
		s.Encryption.TokenFile = filepath.Join(p.root, "broker-access")
		s.Backup = &pgspec.Backup{Repository: pgspec.Repository{S3: s3, Path: "/slot", Stanza: "native", EncryptionEntry: s.Encryption.ActiveEntry}, ArchiveTimeoutSeconds: 60}
		return s
	}
	materialize := func(s pgspec.Spec, p paths) {
		t.Helper()
		for _, path := range []string{p.root, p.socket, filepath.Join(p.root, "backup-lock"), filepath.Join(p.root, "backup-spool")} {
			if err := os.MkdirAll(path, 0700); err != nil {
				t.Fatal(err)
			}
		}
		write(s.Encryption.CAFile, string(ca), 0600)
		write(s.Encryption.TokenFile, "native-slot-access", 0600)
		files, err := render(s, p, nil)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, renderedFile{"bootstrap-initdb.sh", renderInitDBGuard(s, p), true})
		for _, file := range files {
			mode := os.FileMode(0600)
			if file.executable {
				mode = 0700
			}
			write(filepath.Join(p.root, file.name), strings.ReplaceAll(file.content, "/usr/bin/pgbackrest", backrest), mode)
		}
	}
	p := dataPaths(filepath.Join(dir, "p"))
	s := makeSpec(p)
	materialize(s, p)
	command := func(spec pgspec.Spec, binary string, args ...string) *exec.Cmd {
		t.Helper()
		env, err := processCipherEnv(spec)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Env = append(os.Environ(), "TZ=UTC", "PGPASSFILE="+filepath.Join(p.root, "backup.pgpass"))
		cmd.Env = append(cmd.Env, env...)
		return cmd
	}
	run := func(spec pgspec.Spec, binary string, args ...string) {
		t.Helper()
		if out, err := command(spec, binary, args...).CombinedOutput(); err != nil {
			t.Fatalf("%s %v: %v\n%s", filepath.Base(binary), args, err, out)
		}
	}
	ctl := filepath.Join(bin, "pg_ctl")
	start := func(spec pgspec.Spec, p paths) *pgx.Conn {
		t.Helper()
		t.Cleanup(func() { _ = exec.Command(ctl, "-D", p.pgdata, "-m", "immediate", "-w", "stop").Run() })
		run(spec, ctl, "-D", p.pgdata, "-l", filepath.Join(p.root, "postgres.log"), "-o", "-c config_file="+filepath.Join(p.root, "postgresql.conf")+" -c listen_addresses=", "-t", "60", "-w", "start")
		cfg, err := pgx.ParseConfig("")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database = p.socket, 5432, spec.Superuser.Username, spec.Superuser.Password, "postgres"
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}
	write(filepath.Join(p.root, "initdb.password"), s.Superuser.Password, 0600)
	run(s, "/bin/sh", filepath.Join(p.root, "bootstrap-initdb.sh"), "-D", p.pgdata, "-U", s.Superuser.Username, "--pwfile="+filepath.Join(p.root, "initdb.password"), "--auth=scram-sha-256", "--data-checksums")
	conn := start(s, p)
	if err := bootstrapRoles(ctx, conn, s); err != nil {
		t.Fatal(err)
	}
	sql := func(query string) {
		t.Helper()
		if _, err := conn.Exec(ctx, query); err != nil {
			t.Fatal(query, err)
		}
	}
	backup := func(args ...string) {
		t.Helper()
		run(s, filepath.Join(p.root, "pgbackrest-child"), append([]string{"--config=" + filepath.Join(p.root, "pgbackrest.conf"), "--stanza=native"}, args...)...)
	}
	backup("stanza-create")
	sql("CREATE TABLE public.slot_probe(id integer PRIMARY KEY, marker text)")
	sql("INSERT INTO public.slot_probe VALUES (1,'before_slot_cap')")
	var encryptedSource bool
	if err := conn.QueryRow(ctx, "SELECT public.pg_tde_is_encrypted('public.slot_probe'::regclass) AND current_setting('pg_tde.wal_encrypt')='on' AND NOT pg_is_in_recovery()").Scan(&encryptedSource); err != nil || !encryptedSource {
		t.Fatalf("source table/WAL encryption not active: %v: %v", encryptedSource, err)
	}
	// Enough non-TOAST-compressible data to keep the later 1 MiB/s FETCH busy.
	sql("CREATE TABLE public.seed_padding AS SELECT n, string_agg(md5((n*1000+m)::text),'') AS value FROM generate_series(1,50000) n CROSS JOIN generate_series(1,32) m GROUP BY n")
	churn := func() {
		t.Helper()
		for range 8 {
			sql("SELECT pg_logical_emit_message(false,'slot_cap',repeat('x',1024*1024)) FROM generate_series(1,16)")
		}
		backup("check")
		deadline := time.Now().Add(60 * time.Second)
		for {
			var failed, pending int64
			if err := conn.QueryRow(ctx, "SELECT failed_count, (SELECT count(*) FROM pg_ls_archive_statusdir() WHERE name LIKE '%.ready') FROM pg_stat_archiver").Scan(&failed, &pending); err != nil {
				t.Fatal(err)
			}
			if failed != 0 {
				t.Fatalf("source archive failures: %d", failed)
			}
			if pending == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("source archive backlog: %d", pending)
			}
			time.Sleep(50 * time.Millisecond)
		}
		sql("CHECKPOINT")
		sql("CHECKPOINT")
	}
	dsn := "host=" + p.socket + " user=" + s.Replication.Username + " password=" + s.Replication.Password
	t.Run("permanent_replica_archive_then_stream", func(t *testing.T) {
		rp := dataPaths(filepath.Join(dir, "r"))
		rs := makeSpec(rp)
		materialize(rs, rp)
		t.Cleanup(func() {
			if t.Failed() {
				for _, node := range []paths{p, rp} {
					body, _ := os.ReadFile(filepath.Join(node.root, "postgres.log"))
					t.Logf("%s:\n%s", node.root, body)
				}
			}
		})
		run(rs, filepath.Join(rp.root, "pg_tde_basebackup"), "--pgdata="+rp.pgdata, "-X", "stream", "--checkpoint=fast", "-R", "--dbname="+dsn)
		sql("SELECT pg_create_physical_replication_slot('native_permanent',true)")
		// Extract the production Patroni recovery_conf, not a hand-written
		// archive command; pg_ctl only stands in for Patroni's process launcher.
		patroni, err := renderPatroni(rs, rp)
		if err != nil {
			t.Fatal(err)
		}
		var rendered struct {
			Postgresql struct {
				RecoveryConf map[string]string `yaml:"recovery_conf"`
			} `yaml:"postgresql"`
		}
		if err := yaml.Unmarshal([]byte(patroni), &rendered); err != nil {
			t.Fatal(err)
		}
		restore := strings.ReplaceAll(rendered.Postgresql.RecoveryConf["restore_command"], "/usr/bin/pgbackrest", backrest)
		if restore == "" || !strings.Contains(restore, "pg_tde_restore_encrypt") {
			t.Fatal("production encrypted restore_command missing")
		}
		auto := filepath.Join(rp.pgdata, "postgresql.auto.conf")
		body, err := os.ReadFile(auto)
		if err != nil {
			t.Fatal(err)
		}
		quote := func(s string) string {
			return "'" + strings.ReplaceAll(strings.ReplaceAll(s, `\`, `\\`), "'", "''") + "'"
		}
		write(auto, string(body)+"\nprimary_slot_name = 'native_permanent'\nrestore_command = "+quote(restore)+"\n", 0600)
		replica := start(rs, rp)
		var configuredSlot, slotSource, slotFile string
		if err := replica.QueryRow(ctx, "SHOW primary_slot_name").Scan(&configuredSlot); err != nil {
			t.Fatal(err)
		}
		if err := replica.QueryRow(ctx, "SELECT source, COALESCE(sourcefile,'') FROM pg_settings WHERE name='primary_slot_name'").Scan(&slotSource, &slotFile); err != nil {
			t.Fatal(err)
		}
		if configuredSlot != "native_permanent" {
			t.Fatalf("replica primary_slot_name=%q, want native_permanent (source=%s file=%s)", configuredSlot, slotSource, slotFile)
		}
		wait := func(label string, query string) {
			t.Helper()
			deadline := time.Now().Add(60 * time.Second)
			for {
				var ok bool
				if err := replica.QueryRow(ctx, query).Scan(&ok); err != nil {
					t.Fatal(label, err)
				}
				if ok {
					return
				}
				if time.Now().After(deadline) {
					t.Fatal(label)
				}
				time.Sleep(50 * time.Millisecond)
			}
		}
		wait("replica never initially streamed", "SELECT EXISTS(SELECT 1 FROM pg_stat_wal_receiver WHERE status='streaming')")
		var initialSlotActive bool
		if err := conn.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name='native_permanent' AND NOT temporary").Scan(&initialSlotActive); err != nil || !initialSlotActive {
			t.Fatalf("initial streaming did not use permanent slot (primary_slot_name=%q source=%s file=%s): active=%v: %v", configuredSlot, slotSource, slotFile, initialSlotActive, err)
		}
		var identity string
		if err := replica.QueryRow(ctx, "SELECT system_identifier::text FROM pg_control_system()").Scan(&identity); err != nil {
			t.Fatal(err)
		}
		pgVersion := filepath.Join(rp.pgdata, "PG_VERSION")
		beforeInfo, err := os.Stat(pgVersion)
		if err != nil {
			t.Fatal(err)
		}
		beforeVersion, err := os.ReadFile(pgVersion)
		if err != nil {
			t.Fatal(err)
		}
		replica.Close(ctx)
		run(rs, ctl, "-D", rp.pgdata, "-m", "fast", "-w", "stop")
		// This new segment cannot already be in the stopped replica's pg_wal.
		sql("SELECT pg_switch_wal()")
		var segment string
		if err := conn.QueryRow(ctx, "SELECT pg_walfile_name(pg_current_wal_insert_lsn())").Scan(&segment); err != nil {
			t.Fatal(err)
		}
		sql("INSERT INTO public.slot_probe VALUES (2,'archive_after_slot_cap')")
		churn()
		var lost bool
		if err := conn.QueryRow(ctx, "SELECT wal_status='lost' AND invalidation_reason='wal_removed' FROM pg_replication_slots WHERE slot_name='native_permanent'").Scan(&lost); err != nil || !lost {
			t.Fatalf("permanent slot did not invalidate at cap: lost=%v: %v", lost, err)
		}
		if _, err := os.Stat(filepath.Join(p.pgdata, "pg_wal", segment)); !os.IsNotExist(err) {
			t.Fatalf("required source WAL %s still locally available: %v", segment, err)
		}
		// Explicitly prove S3 holds the removed segment before restart.
		backup("archive-get", segment, filepath.Join(dir, "removed-source-wal"))
		// Run the shipped Patroni 4.1.5 slot cycle on both majors, rather than
		// expecting pg_ctl to manage slots. PostgreSQL 18 rejects streaming on
		// the invalidated slot until this drop/recreate cycle has run.
		// https://github.com/patroni/patroni/blob/v4.1.5/patroni/postgresql/slots.py#L387-L409
		// https://github.com/patroni/patroni/blob/v4.1.5/patroni/postgresql/slots.py#L450-L459
		// https://github.com/patroni/patroni/blob/v4.1.5/patroni/postgresql/slots.py#L593-L608
		t.Logf("running Patroni 4.1.5 invalidated-slot cycle on PostgreSQL %d", major)
		sql("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='native_permanent' AND slot_type='physical' AND wal_status='lost' AND NOT active")
		sql("SELECT pg_create_physical_replication_slot('native_permanent',true) WHERE NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name='native_permanent' AND slot_type='physical')")
		replica = start(rs, rp)
		if err := replica.QueryRow(ctx, "SHOW primary_slot_name").Scan(&configuredSlot); err != nil || configuredSlot != "native_permanent" {
			t.Fatalf("restarted replica lost primary_slot_name: %q: %v", configuredSlot, err)
		}
		wait("replica did not recover archived marker", "SELECT EXISTS(SELECT 1 FROM public.slot_probe WHERE id=2 AND marker='archive_after_slot_cap')")
		log, err := os.ReadFile(filepath.Join(rp.root, "postgres.log"))
		if err != nil || !strings.Contains(string(log), "restored log file \""+segment+"\" from archive") {
			t.Fatalf("removed segment was not recovered through rendered restore_command: %v\n%s", err, log)
		}
		var encryptedReplica bool
		if err := replica.QueryRow(ctx, "SELECT public.pg_tde_is_encrypted('public.slot_probe'::regclass) AND current_setting('pg_tde.wal_encrypt')='on' AND pg_is_in_recovery()").Scan(&encryptedReplica); err != nil || !encryptedReplica {
			t.Fatalf("replica table/WAL encryption not active in recovery: %v: %v", encryptedReplica, err)
		}
		var afterIdentity string
		if err := replica.QueryRow(ctx, "SELECT system_identifier::text FROM pg_control_system()").Scan(&afterIdentity); err != nil || afterIdentity != identity {
			t.Fatalf("replica identity changed: %s -> %s: %v", identity, afterIdentity, err)
		}
		afterInfo, err := os.Stat(pgVersion)
		if err != nil {
			t.Fatal(err)
		}
		afterVersion, err := os.ReadFile(pgVersion)
		if err != nil || !bytes.Equal(beforeVersion, afterVersion) || !os.SameFile(beforeInfo, afterInfo) {
			t.Fatalf("replica was re-seeded (PG_VERSION replaced): %v", err)
		}
		wait("archive caught up but permanent-slot streaming did not resume", "SELECT EXISTS(SELECT 1 FROM pg_stat_wal_receiver WHERE status='streaming')")
		// Disable timeout-driven archiving for this phase so a slow replay
		// cannot turn the supposed streaming control into an archive read.
		sql("ALTER SYSTEM SET archive_timeout = '0'")
		sql("SELECT pg_reload_conf()")
		defer func() {
			sql("ALTER SYSTEM RESET archive_timeout")
			sql("SELECT pg_reload_conf()")
		}()
		reloadDeadline := time.Now().Add(5 * time.Second)
		for {
			var disabled bool
			if err := conn.QueryRow(ctx, "SELECT current_setting('archive_timeout')='0'").Scan(&disabled); err != nil {
				t.Fatal(err)
			}
			if disabled {
				break
			}
			if time.Now().After(reloadDeadline) {
				t.Fatal("source did not disable archive_timeout for streaming proof")
			}
			time.Sleep(20 * time.Millisecond)
		}
		sql("INSERT INTO public.slot_probe VALUES (3,'streaming_after_archive')")
		var markerSegment string
		if err := conn.QueryRow(ctx, "SELECT pg_walfile_name(pg_current_wal_flush_lsn())").Scan(&markerSegment); err != nil {
			t.Fatal(err)
		}
		wait("post-archive streaming marker missing", "SELECT EXISTS(SELECT 1 FROM public.slot_probe WHERE id=3 AND marker='streaming_after_archive')")
		var currentSegment string
		if err := conn.QueryRow(ctx, "SELECT pg_walfile_name(pg_current_wal_insert_lsn())").Scan(&currentSegment); err != nil || currentSegment != markerSegment {
			t.Fatalf("streaming control segment closed during replay: marker=%s current=%s: %v", markerSegment, currentSegment, err)
		}
		if _, err := os.Stat(filepath.Join(p.pgdata, "pg_wal", "archive_status", markerSegment+".done")); !os.IsNotExist(err) {
			t.Fatalf("streaming marker WAL was archived (or archive absence unknown): %s: %v", markerSegment, err)
		}
	})
	t.Run("fetch_seed_invalidated_fails_closed", func(t *testing.T) {
		fp := dataPaths(filepath.Join(dir, "failed"))
		fs := makeSpec(fp)
		materialize(fs, fp)
		seed := command(fs, filepath.Join(fp.root, "pg_tde_basebackup"), "--pgdata="+fp.pgdata, "-X", "stream", "--checkpoint=fast", "--max-rate=1M", "-R", "--dbname="+dsn)
		var output bytes.Buffer
		seed.Stdout, seed.Stderr = &output, &output
		if err := seed.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- seed.Wait() }()
		t.Cleanup(func() { _ = seed.Process.Kill() })
		deadline := time.Now().Add(30 * time.Second)
		var slot string
		for {
			var transferring bool
			if err := conn.QueryRow(ctx, "SELECT COALESCE((SELECT slot_name FROM pg_replication_slots WHERE temporary AND slot_name LIKE 'kk_seed_%' LIMIT 1),''), EXISTS(SELECT 1 FROM pg_stat_progress_basebackup WHERE phase='streaming database files')").Scan(&slot, &transferring); err != nil {
				t.Fatal(err)
			}
			if slot != "" && transferring {
				break
			}
			select {
			case err := <-done:
				t.Fatalf("seed exited before cap invalidation: %v\n%s", err, output.String())
			default:
			}
			if time.Now().After(deadline) {
				t.Fatal("seed never entered throttled database transfer with temporary slot")
			}
			time.Sleep(20 * time.Millisecond)
		}
		churn()
		// Invalidating a temporary slot may terminate its owner and drop the
		// slot immediately. Preserve native server evidence, rather than
		// requiring the lost row to survive long enough for a SQL snapshot.
		log, err := os.ReadFile(filepath.Join(p.root, "postgres.log"))
		if err != nil {
			t.Fatal(err)
		}
		invalidated := false
		lines := strings.Split(string(log), "\n")
		for i, line := range lines {
			level := strings.Index(line, "LOG:")
			if level < 0 || !strings.Contains(line[level:], "terminating process ") || !strings.HasSuffix(line, " to release replication slot \""+slot+"\"") || i+2 >= len(lines) {
				continue
			}
			// DETAIL and HINT must belong to this exact logger timestamp/PID,
			// not another slot release or an unrelated cap diagnostic.
			prefix := line[:level]
			detail, hint := lines[i+1], lines[i+2]
			if strings.HasPrefix(detail, prefix+"DETAIL:") && strings.Contains(detail, "The slot's restart_lsn ") && strings.Contains(detail, " exceeds the limit by ") && strings.HasSuffix(detail, " bytes.") &&
				strings.HasPrefix(hint, prefix+"HINT:") && strings.Contains(hint, `increase "max_slot_wal_keep_size"`) {
				invalidated = true
				break
			}
		}
		if !invalidated {
			t.Fatalf("source did not report native FETCH slot invalidation for %s:\n%s", slot, log)
		}
		select {
		case err := <-done:
			if err == nil {
				t.Fatalf("invalidated FETCH seed succeeded:\n%s", output.String())
			}
		case <-time.After(2 * time.Minute):
			t.Fatal("invalidated FETCH seed stalled instead of failing closed")
		}
		if !strings.Contains(strings.ToLower(output.String()), "requested wal segment") || !strings.Contains(strings.ToLower(output.String()), "removed") {
			t.Fatalf("seed failed for something other than native removed-WAL failure:\n%s", output.String())
		}
		if slots, err := seedSlotsReleased(ctx, conn); err != nil || slots != 0 {
			t.Fatalf("invalidated FETCH seed leaked temporary slot: %d: %v", slots, err)
		}
		for _, receipt := range []string{encryptionBootstrapReceipt, "bootstrap-generation.json"} {
			if _, err := os.Stat(filepath.Join(fp.root, receipt)); !os.IsNotExist(err) {
				t.Fatalf("failed seed published completion receipt %s: %v", receipt, err)
			}
		}
	})
}
