// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"bytes"
	"context"
	"io"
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
)

// TestNativeEncryptedPromotion exercises the rendered seed wrapper with Patroni's
// actual -X stream arguments, a slow transfer, and WAL churn beyond max_wal_size.
// No archive checksum/header checks are disabled. The plain case is the control.
func TestNativeEncryptedPromotion(t *testing.T) {
	bin := os.Getenv("KARAKORAM_TEST_PGTDE_BIN")
	backrest := os.Getenv("KARAKORAM_TEST_PGBACKREST_260_BIN")
	weed := os.Getenv("KARAKORAM_TEST_SEAWEED_BIN")
	if bin == "" || backrest == "" || weed == "" {
		t.Skip("pinned pg_tde, pgBackRest 2.60 and SeaweedFS native binaries required")
	}
	version, err := exec.CommandContext(t.Context(), backrest, "version").CombinedOutput()
	major := nativeEncryptionMajor(t, bin)
	if err != nil || strings.TrimSpace(string(version)) != "pgBackRest 2.60.0" {
		t.Fatalf("required pgBackRest 2.60.0: %v: %s", err, version)
	}
	for _, encrypted := range []bool{false, true} {
		name := "plain"
		if encrypted {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
			defer cancel()
			dir, err := os.MkdirTemp("", "pg-promote-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			s3 := nativeRestoreS3(t, ctx, weed, filepath.Join(dir, "s3"))
			certificate, ca, err := keybroker.NewEphemeralTLS()
			if err != nil {
				t.Fatal(err)
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			broker := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: "native-promotion-access", Certificate: certificate}, &nativeTDEStore{records: map[string][]keybroker.Version{}}, nil)
			defer broker.Close()
			go func() { _ = broker.Serve(ln) }()
			write := func(path, body string, mode os.FileMode) {
				t.Helper()
				if err := os.WriteFile(path, []byte(body), mode); err != nil {
					t.Fatal(err)
				}
			}
			makeSpec := func(p paths) pgspec.Spec {
				s := encryptedSpec()
				s.BinDir, s.ListenHost = bin, ""
				s.Postgres.ClientCIDRs = nil
				s.Postgres.Parameters = map[string]string{"wal_keep_size": "0", "max_wal_size": "64MB", "min_wal_size": "32MB"}
				s.Backup = &pgspec.Backup{Repository: pgspec.Repository{S3: s3, Path: "/promotion", Stanza: "native"}, ArchiveTimeoutSeconds: 60}
				s.Major = major
				if encrypted {
					s.Encryption.BrokerURL = "https://" + ln.Addr().String()
					s.Encryption.CAFile = filepath.Join(p.root, "broker-ca.pem")
					s.Encryption.TokenFile = filepath.Join(p.root, "broker-access")
					s.Backup.Repository.EncryptionEntry = s.Encryption.ActiveEntry
				} else {
					s.Encryption = nil
				}
				return s
			}
			materialize := func(s pgspec.Spec, p paths) {
				t.Helper()
				for _, path := range []string{p.root, p.socket, filepath.Join(p.root, "backup-lock"), filepath.Join(p.root, "backup-spool")} {
					if err := os.MkdirAll(path, 0700); err != nil {
						t.Fatal(err)
					}
				}
				if encrypted {
					write(s.Encryption.CAFile, string(ca), 0600)
					write(s.Encryption.TokenFile, "native-promotion-access", 0600)
				}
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
			p, rp := dataPaths(filepath.Join(dir, "p")), dataPaths(filepath.Join(dir, "r"))
			command := func(s pgspec.Spec, binary string, args ...string) *exec.Cmd {
				t.Helper()
				cmd := exec.CommandContext(ctx, binary, args...)
				env, err := processCipherEnv(s)
				if err != nil {
					t.Fatal(err)
				}
				cmd.Env = append(os.Environ(), "PGPASSFILE="+filepath.Join(p.root, "backup.pgpass"))
				cmd.Env = append(cmd.Env, env...)
				return cmd
			}
			run := func(s pgspec.Spec, binary string, args ...string) {
				t.Helper()
				if output, err := command(s, binary, args...).CombinedOutput(); err != nil {
					t.Fatalf("%s: %v\n%s", filepath.Base(binary), err, output)
				}
			}
			s, rs := makeSpec(p), makeSpec(rp)
			materialize(s, p)
			materialize(rs, rp)
			password := filepath.Join(p.root, "initdb.password")
			write(password, s.Superuser.Password, 0600)
			run(s, "/bin/sh", filepath.Join(p.root, "bootstrap-initdb.sh"), "-D", p.pgdata, "-U", s.Superuser.Username, "--pwfile="+password, "--auth=scram-sha-256", "--data-checksums")
			ctl := filepath.Join(bin, "pg_ctl")
			defer func() {
				for _, paths := range []paths{rp, p} {
					_ = exec.Command(ctl, "-D", paths.pgdata, "-m", "immediate", "-w", "stop").Run()
				}
			}()
			defer func() {
				if t.Failed() {
					for _, paths := range []paths{p, rp} {
						if body, err := os.ReadFile(filepath.Join(paths.root, "postgres.log")); err == nil {
							t.Logf("%s postgres diagnostics:\n%s", paths.root, body)
						}
					}
				}
			}()
			run(s, ctl, "-D", p.pgdata, "-l", filepath.Join(p.root, "postgres.log"), "-o", "-c config_file="+filepath.Join(p.root, "postgresql.conf")+" -c listen_addresses=", "-w", "start")
			cfg, err := pgx.ParseConfig("")
			if err != nil {
				t.Fatal(err)
			}
			cfg.Host, cfg.Port, cfg.User, cfg.Password, cfg.Database = p.socket, 5432, s.Superuser.Username, s.Superuser.Password, "postgres"
			conn, err := pgx.ConnectConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close(ctx)
			if err := bootstrapRoles(ctx, conn, s); err != nil {
				t.Fatal(err)
			}
			run(s, backrest, "--config="+filepath.Join(p.root, "pgbackrest.conf"), "--stanza=native", "stanza-create")
			if _, err := conn.Exec(ctx, "CREATE TABLE public.promotion_probe AS SELECT n, repeat(md5(n::text),16) value FROM generate_series(1,50000) n"); err != nil {
				t.Fatal(err)
			}
			seedBinary := filepath.Join(bin, "pg_basebackup")
			if encrypted {
				seedBinary = filepath.Join(rp.root, "pg_tde_basebackup")
			}
			dsn := "host=" + p.socket + " user=" + s.Replication.Username + " password=" + s.Replication.Password
			seed := command(rs, seedBinary, "--pgdata="+rp.pgdata, "-X", "stream", "--checkpoint=fast", "--max-rate=1M", "-R", "--dbname="+dsn)
			var seedOutput bytes.Buffer
			seed.Stdout, seed.Stderr = &seedOutput, &seedOutput
			if err := seed.Start(); err != nil {
				t.Fatal(err)
			}
			seedDone := make(chan error, 1)
			go func() { seedDone <- seed.Wait() }()
			if encrypted {
				deadline := time.Now().Add(5 * time.Second)
				for {
					var slots int
					if err := conn.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE temporary AND slot_name LIKE 'kk_seed_%'").Scan(&slots); err != nil {
						t.Fatal(err)
					}
					if slots > 0 {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("rendered seed omitted WAL-retention slot")
					}
					time.Sleep(20 * time.Millisecond)
				}
			}
			transferDeadline := time.Now().Add(30 * time.Second)
			for {
				var transferring bool
				if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_stat_progress_basebackup WHERE phase = 'streaming database files')").Scan(&transferring); err != nil {
					t.Fatal(err)
				}
				if transferring {
					break
				}
				if time.Now().After(transferDeadline) {
					t.Fatal("native seed did not enter database transfer")
				}
				time.Sleep(20 * time.Millisecond)
			}
			if _, err := conn.Exec(ctx, "INSERT INTO public.promotion_probe VALUES (0,'native_promotion_wal_marker')"); err != nil {
				t.Fatal(err)
			}
			for range 4 {
				if _, err := conn.Exec(ctx, "SELECT pg_logical_emit_message(false,'promotion',repeat('x',1024*1024)) FROM generate_series(1,24)"); err != nil {
					t.Fatal(err)
				}
				if _, err := conn.Exec(ctx, "CHECKPOINT"); err != nil {
					t.Fatal(err)
				}
			}
			if encrypted {
				var retained int64
				if err := conn.QueryRow(ctx, "SELECT COALESCE(max(pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)),0)::bigint FROM pg_replication_slots WHERE temporary AND slot_name LIKE 'kk_seed_%'").Scan(&retained); err != nil || retained <= 64<<20 {
					t.Fatalf("slow seed did not protect churn beyond max_wal_size: %d, %v", retained, err)
				}
			}
			var sourceLSN string
			if err := conn.QueryRow(ctx, "SELECT pg_current_wal_flush_lsn()::text").Scan(&sourceLSN); err != nil {
				t.Fatal(err)
			}
			if err := <-seedDone; err != nil {
				t.Fatalf("seed: %v\n%s", err, seedOutput.String())
			}
			if encrypted && !strings.Contains(seedOutput.String(), "encrypted replica seed verified WAL method: fetch") {
				t.Fatal("rendered seed did not positively verify its native WAL method")
			}
			if encrypted {
				if slots, err := seedSlotsReleased(ctx, conn); err != nil || slots != 0 {
					t.Fatalf("seed retained temporary slot: %d, %v", slots, err)
				}
			}
			marker := []byte("native_promotion_wal_marker")
			markerFound := false
			buffer := make([]byte, 64<<10)
			if err := filepath.WalkDir(filepath.Join(rp.pgdata, "pg_wal"), func(path string, entry os.DirEntry, err error) error {
				if err != nil || entry.IsDir() {
					return err
				}
				file, err := os.Open(path)
				if err != nil {
					return err
				}
				defer file.Close()
				carry := 0
				for {
					n, err := file.Read(buffer[carry:])
					total := carry + n
					if bytes.Contains(buffer[:total], marker) {
						markerFound = true
					}
					if err == io.EOF {
						return nil
					}
					if err != nil {
						return err
					}
					carry = min(len(marker)-1, total)
					copy(buffer[:carry], buffer[total-carry:total])
				}
			}); err != nil {
				t.Fatal(err)
			}
			if encrypted && markerFound {
				t.Fatal("plaintext marker present in encrypted seeded WAL")
			}
			if !encrypted && !markerFound {
				t.Fatal("plaintext control marker absent from seeded WAL")
			}
			if encrypted {
				failedDir := filepath.Join(dir, "failed-seed")
				if output, err := command(rs, seedBinary, "--pgdata="+failedDir, "--dbname="+dsn, "--invalid-promotion-probe-option").CombinedOutput(); err == nil {
					t.Fatalf("invalid native seed unexpectedly succeeded: %s", output)
				}
				if slots, err := seedSlotsReleased(ctx, conn); err != nil || slots != 0 {
					t.Fatalf("failed seed leaked temporary slot: %d, %v", slots, err)
				}
			}
			run(rs, ctl, "-D", rp.pgdata, "-l", filepath.Join(rp.root, "postgres.log"), "-o", "-c config_file="+filepath.Join(rp.root, "postgresql.conf")+" -c listen_addresses=", "-w", "start")
			rcfg := cfg.Copy()
			rcfg.Host = rp.socket
			replica, err := pgx.ConnectConfig(ctx, rcfg)
			if err != nil {
				t.Fatal(err)
			}
			defer replica.Close(ctx)
			replayDeadline := time.Now().Add(30 * time.Second)
			for {
				var replayed bool
				if err := replica.QueryRow(ctx, "SELECT COALESCE(pg_last_wal_replay_lsn() >= $1::pg_lsn, false)", sourceLSN).Scan(&replayed); err != nil {
					t.Fatal(err)
				}
				if replayed {
					break
				}
				if time.Now().After(replayDeadline) {
					t.Fatalf("seeded replica did not replay source final LSN %s", sourceLSN)
				}
				time.Sleep(20 * time.Millisecond)
			}
			run(s, ctl, "-D", p.pgdata, "-m", "fast", "-w", "stop")
			run(rs, ctl, "-D", rp.pgdata, "-w", "promote")
			var total, initial, markers int64
			if err := replica.QueryRow(ctx, "SELECT count(*), count(*) FILTER (WHERE n BETWEEN 1 AND 50000 AND value = repeat(md5(n::text),16)), count(*) FILTER (WHERE n = 0 AND value = 'native_promotion_wal_marker') FROM public.promotion_probe").Scan(&total, &initial, &markers); err != nil {
				t.Fatal(err)
			}
			if total != 50001 || initial != 50000 || markers != 1 {
				t.Fatalf("promoted rows: total=%d initial=%d marker=%d; want 50001, 50000, 1", total, initial, markers)
			}
			var segment string
			if err := replica.QueryRow(ctx, "SELECT pg_walfile_name(pg_switch_wal())").Scan(&segment); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(30 * time.Second)
			for {
				var failed, pending int64
				if err := replica.QueryRow(ctx, "SELECT failed_count, (SELECT count(*) FROM pg_ls_archive_statusdir() WHERE name LIKE '%.ready') FROM pg_stat_archiver").Scan(&failed, &pending); err != nil {
					t.Fatal(err)
				}
				if failed != 0 {
					t.Fatalf("promoted archive failed %d times; inspect %s", failed, filepath.Join(rp.root, "postgres.log"))
				}
				if pending == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("promoted WAL backlog did not drain: %d", pending)
				}
				time.Sleep(100 * time.Millisecond)
			}
			run(rs, backrest, "--config="+filepath.Join(rp.root, "pgbackrest.conf"), "--stanza=native", "archive-get", segment, filepath.Join(dir, "archived-wal"))
		})
	}
}

// seedSlotsReleased waits until no replica-seed slot remains. The seed session's
// backend drops its temporary slot when it exits, which can trail the seed
// client's own exit under load.
func seedSlotsReleased(ctx context.Context, conn *pgx.Conn) (int, error) {
	var slots int
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		err := conn.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'kk_seed_%'").Scan(&slots)
		if err != nil || slots == 0 || time.Now().After(deadline) {
			return slots, err
		}
	}
}
