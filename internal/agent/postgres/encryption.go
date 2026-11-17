// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"golang.org/x/sys/unix"
)

func attachEncryption(s *pgspec.Spec, cfg agentapi.MemberConfig, runtime agent.EncryptionRuntime) error {
	if cfg.Encryption == nil {
		return nil
	}
	if runtime == nil || !runtime.Ready() {
		return errors.New("encryption locked")
	}
	s.Encryption = &pgspec.TDE{BrokerURL: runtime.BrokerURL(), TokenFile: runtime.TokenFile(), CAFile: runtime.CAFile(), ActiveEntry: runtime.ActiveEntry(), BackupKey: runtime.BackupKey}
	if s.Backup != nil {
		s.Backup.Repository.EncryptionEntry = runtime.ActiveEntry()
		for i := range s.Backup.AdditionalRepositories {
			s.Backup.AdditionalRepositories[i].EncryptionEntry = runtime.ActiveEntry()
		}
	}
	return nil
}

func cipherEnv(s pgspec.Spec, entry string) ([]string, error) {
	if s.Encryption == nil {
		return nil, nil
	}
	if entry == "" {
		entry = s.Encryption.ActiveEntry
	}
	key, err := s.Encryption.BackupKey(entry, encryption.PurposePgBackRest)
	if err != nil {
		return nil, errors.New("backup encryption key unavailable")
	}
	defer encryption.Zero(key)
	return []string{"PGBACKREST_REPO1_CIPHER_PASS=" + base64.StdEncoding.EncodeToString(key)}, nil
}

// Process children inherit active repository keys. The restore source uses a
// separate variable, selected only by the child running the restore config.
func processCipherEnv(s pgspec.Spec) ([]string, error) {
	env, err := cipherEnv(s, "")
	if err != nil || s.Encryption == nil {
		return env, err
	}
	add := func(index int, entry string) error {
		values, err := cipherEnv(s, entry)
		if err != nil {
			return err
		}
		env = append(env, strings.Replace(values[0], "REPO1_", fmt.Sprintf("REPO%d_", index), 1))
		return nil
	}
	if s.Backup != nil {
		for i, repo := range s.Backup.AdditionalRepositories {
			if err := add(i+2, repo.EncryptionEntry); err != nil {
				return nil, err
			}
		}
	}
	if s.Bootstrap != nil && s.Bootstrap.Restore != nil {
		if s.Bootstrap.Restore.Source.EncryptionEntry == "" {
			return nil, errors.New("encrypted restore requires its source keyring entry")
		}
		values, err := cipherEnv(s, s.Bootstrap.Restore.Source.EncryptionEntry)
		if err != nil {
			return nil, err
		}
		env = append(env, strings.Replace(values[0], "PGBACKREST_REPO1_CIPHER_PASS=", "KARAKORAM_RESTORE_CIPHER_PASS=", 1))
	}
	return env, nil
}

// Standalone bootstrap and restore actions execute pgBackRest directly rather
// than through Patroni's child script, so select the source key here too.
func backupCipherEnv(s pgspec.Spec, p paths, args []string) ([]string, error) {
	if s.Encryption != nil && s.Bootstrap != nil && s.Bootstrap.Restore != nil {
		config := "--config=" + filepath.Join(p.root, "pgbackrest-restore.conf")
		for _, arg := range args {
			if arg == config {
				if s.Bootstrap.Restore.Source.EncryptionEntry == "" {
					return nil, errors.New("encrypted restore requires its source keyring entry")
				}
				return cipherEnv(s, s.Bootstrap.Restore.Source.EncryptionEntry)
			}
		}
	}
	return processCipherEnv(s)
}

func renderRestoreRepository(r pgspec.Repository, p paths, caFile, username string) string {
	return renderRepositoryIndex(r, p, caFile, username, 1)
}

func wrapTDE(command, wrapper string) string {
	return wrapper + " %f %p \"" + strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "$", "\\$", "`", "\\`").Replace(command) + "\""
}

// Existing postmasters cannot acquire new environment variables on reload.
// Expand the immutable active passphrase for newly added archive repositories
// when the child starts, without persisting any passphrase or restarting PG.
func encryptedPgBackRestScript(s pgspec.Spec, p paths) string {
	var script strings.Builder
	script.WriteString("#!/bin/sh\nset -eu\nexport TZ=UTC\n: \"${PGBACKREST_REPO1_CIPHER_PASS:?backup encryption key unavailable}\"\n")
	if s.Bootstrap != nil && s.Bootstrap.Restore != nil {
		script.WriteString("for arg do\ncase \"$arg\" in\n")
		script.WriteString(shellQuote("--config=" + filepath.Join(p.root, "pgbackrest-restore.conf")))
		script.WriteString(") export PGBACKREST_REPO1_CIPHER_PASS=\"${KARAKORAM_RESTORE_CIPHER_PASS:?restore encryption key unavailable}\" ;;\nesac\ndone\n")
	}
	if s.Backup != nil {
		for i := range s.Backup.AdditionalRepositories {
			fmt.Fprintf(&script, "export PGBACKREST_REPO%d_CIPHER_PASS=\"$PGBACKREST_REPO1_CIPHER_PASS\"\n", i+2)
		}
	}
	script.WriteString("exec /usr/bin/pgbackrest \"$@\"\n")
	return script.String()
}

func principalSQL(suffix string) string {
	server, def := sqlQuote("server-"+suffix), sqlQuote("default-"+suffix)
	return "SELECT public.pg_tde_create_key_using_global_key_provider(" + server + ", 'karakoram');\n" +
		"SELECT public.pg_tde_set_server_key_using_global_key_provider(" + server + ", 'karakoram');\n" +
		"SELECT public.pg_tde_create_key_using_global_key_provider(" + def + ", 'karakoram');\n" +
		"SELECT public.pg_tde_set_default_key_using_global_key_provider(" + def + ", 'karakoram');\n"
}

const encryptionBackupLock int64 = 0x6b6b746465000001

// These are encrypted principal/WAL maps and public provider descriptors, not
// plaintext keys. Seeding verifies their manifest after native archive extraction.
const encryptionExportSQL = `
CREATE SCHEMA IF NOT EXISTS _karakoram;
REVOKE ALL ON SCHEMA _karakoram FROM PUBLIC;
CREATE OR REPLACE FUNCTION _karakoram.tde_bootstrap_files()
RETURNS TABLE(name text, data text)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog
AS $tde$
 SELECT file, replace(encode(pg_read_binary_file('pg_tde/' || file), 'base64'), E'\n', '')
 FROM pg_ls_dir('pg_tde') AS file
 WHERE file IN ('1663_keys', '1664_providers', 'wal_keys', 'keys_version')
 ORDER BY file
$tde$;
REVOKE ALL ON FUNCTION _karakoram.tde_bootstrap_files() FROM PUBLIC;
`

func encryptionBootstrapSQL(s pgspec.Spec, p paths) (string, error) {
	e := s.Encryption
	access, err := filepath.Rel(p.pgdata, e.TokenFile)
	if err != nil {
		return "", errors.New("invalid broker access path")
	}
	ca, err := filepath.Rel(p.pgdata, e.CAFile)
	if err != nil {
		return "", errors.New("invalid broker CA path")
	}
	// Relative paths survive physical replication and cross-cluster restores.
	// Every native tool launcher runs from its target PGDATA, like postgres.
	provider := "SELECT pg_tde_add_global_key_provider_vault_v2('karakoram', " + sqlQuote(e.BrokerURL) + ", 'karakoram', " + sqlQuote(access) + ", " + sqlQuote(ca) + ") WHERE NOT EXISTS (SELECT FROM pg_tde_list_all_global_key_providers() WHERE name = 'karakoram');\n"
	// Key creation can reach the broker before interrupted SQL commits.
	// Reuse that immutable key instead of overwriting it.
	keys := ""
	for _, kind := range []string{"server", "default"} {
		name := sqlQuote(kind + "-" + s.Member + "-initial")
		set := "PERFORM pg_tde_set_" + kind + "_key_using_global_key_provider(" + name + ", 'karakoram');"
		keys += "DO $kk$ BEGIN IF (SELECT key_name FROM pg_tde_" + kind + "_key_info()) IS NULL THEN BEGIN " + set +
			" EXCEPTION WHEN invalid_parameter_value THEN PERFORM pg_tde_create_key_using_global_key_provider(" + name + ", 'karakoram'); " + set +
			" END; END IF; END $kk$;\n"
	}
	return "CREATE EXTENSION IF NOT EXISTS pg_tde;\n" + provider + keys + encryptionExportSQL, nil
}

const encryptionBootstrapPending = "encryption-bootstrap-pending.json"
const encryptionBootstrapReceipt = "encryption-bootstrap.json"
const encryptionBootstrapLock = "encryption-bootstrap.lock"

func lockEncryptionBootstrap(p paths) (func(), error) {
	lock, err := os.OpenFile(filepath.Join(p.root, encryptionBootstrapLock), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lock.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, &agent.RetryableApplyError{Err: errors.New("encrypted PostgreSQL bootstrap is in progress")}
		}
		return nil, err
	}
	return func() { lock.Close() }, nil
}

func encryptionLockScript(p paths) string {
	return "exec 9>" + shellQuote(filepath.Join(p.root, encryptionBootstrapLock)) + "\nflock -x 9\n"
}

func recordEncryptionBootstrap(s pgspec.Spec, p paths) error {
	if s.Encryption == nil {
		return nil
	}
	unlock, err := lockEncryptionBootstrap(p)
	if err != nil {
		return err
	}
	defer unlock()
	if err := durableJSON(filepath.Join(p.root, encryptionBootstrapReceipt), true); err != nil {
		return err
	}
	return clearEncryptionBootstrapPending(p)
}

func beginEncryptionPhysicalSeed(s pgspec.Spec, p paths) error {
	if s.Encryption == nil {
		return nil
	}
	unlock, err := lockEncryptionBootstrap(p)
	if err != nil {
		return err
	}
	defer unlock()
	// A physical copy supersedes the local initdb attempt even if copying fails.
	return clearEncryptionBootstrapPending(p)
}

func clearEncryptionBootstrapPending(p paths) error {
	for _, name := range encryptionBootstrapObsoleteFiles {
		if err := os.Remove(filepath.Join(p.root, name)); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if err := os.Remove(filepath.Join(p.root, encryptionBootstrapPending)); err != nil && !os.IsNotExist(err) {
		return err
	}
	dir, err := os.Open(p.root)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// Native seed/restore scripts publish the same receipt as local bootstrap,
// without executing any SQL against the copied database.
func encryptionReceiptScript(p paths) string {
	return "(\n" + encryptionLockScript(p) + encryptionReceiptLockedScript(p) + ")\n"
}

func encryptionReceiptLockedScript(p paths) string {
	receipt := filepath.Join(p.root, encryptionBootstrapReceipt)
	return "printf 'true\\n' > " + shellQuote(receipt+".tmp") + "\n" +
		"sync " + shellQuote(receipt+".tmp") + "\nmv " + shellQuote(receipt+".tmp") + " " + shellQuote(receipt) + "\n" +
		"sync " + shellQuote(p.root) + "\n" + encryptionClearPendingLockedScript(p)
}

func encryptionClearPendingScript(p paths) string {
	return "(\n" + encryptionLockScript(p) + encryptionClearPendingLockedScript(p) + ")\n"
}

func encryptionClearPendingLockedScript(p paths) string {
	files := shellQuote(filepath.Join(p.root, encryptionBootstrapPending))
	for _, name := range encryptionBootstrapObsoleteFiles {
		files += " " + shellQuote(filepath.Join(p.root, name))
	}
	return "rm -f -- " + files + "\nsync " + shellQuote(p.root) + "\n"
}

// Bootstrap runs a private, socket-only postmaster before the first public start.
// Only extension catalogs and principal-key metadata exist before WAL encryption.
// Both single-node init and Patroni's initdb guard use this same script.
func encryptionBootstrapScript(s pgspec.Spec, p paths) string {
	bin := func(name string) string { return shellQuote(filepath.Join(s.BinDir, name)) }
	ctl := bin("pg_ctl") + " -D " + shellQuote(p.pgdata)
	options := "-c config_file=" + filepath.Join(p.root, "postgresql.conf") + " -c listen_addresses= -c pg_tde.wal_encrypt=off -c pg_tde.enforce_encryption=off -c default_table_access_method=heap -c archive_mode=off -c logging_collector=on -c log_destination=jsonlog -c log_error_verbosity=verbose -c log_directory=" + p.root + " -c log_filename=encryption-bootstrap-native"
	psql := bin("psql") + " -X -h " + shellQuote(p.socket) + " -U " + shellQuote(s.Superuser.Username) + " -v ON_ERROR_STOP=1 -v VERBOSITY=verbose"
	return "#!/bin/sh\nset -eu\numask 077\nexport PGPASSFILE=" + shellQuote(filepath.Join(p.root, "backup.pgpass")) + "\n" +
		"exec 9>" + shellQuote(filepath.Join(p.root, encryptionBootstrapLock)) + "\n" +
		"if [ \"${1-}\" = --no-wait ]; then flock -n -E 75 9; else flock -x 9; fi\n" +
		"if [ -e " + shellQuote(filepath.Join(p.root, encryptionBootstrapReceipt)) + " ]; then\n" + encryptionClearPendingLockedScript(p) + "exit 0\nfi\n" +
		"if [ ! -e " + shellQuote(filepath.Join(p.root, encryptionBootstrapPending)) + " ]; then exit 0; fi\n" +
		"if [ -e " + shellQuote(filepath.Join(p.root, "encryption-bootstrap-terminal.json")) + " ]; then exit 78; fi\n" +
		"exec >" + shellQuote(filepath.Join(p.root, "encryption-bootstrap.stderr")) + " 2>&1\n" +
		"stage() { printf '%s\\n' \"$1\" > " + shellQuote(filepath.Join(p.root, "encryption-bootstrap.stage")) + "; }\n" +
		"rm -f -- " + shellQuote(filepath.Join(p.root, "encryption-bootstrap.exit")) + " " + shellQuote(filepath.Join(p.root, encryptionBootstrapDiagnosticFile)) + "\n" +
		"finish() { rc=$?; " + ctl + " -m immediate -w stop 9>&- >/dev/null 2>&1 || :; printf '%s\\n' \"$rc\" > " + shellQuote(filepath.Join(p.root, "encryption-bootstrap.exit")) + "; }\ntrap finish EXIT\ntrap 'exit 129' HUP\ntrap 'exit 130' INT\ntrap 'exit 143' TERM\n" +
		"stage postmaster-start\n" +
		// Only the controlling shell may retain the lock after a native fork.
		"if " + ctl + " status 9>&- >/dev/null 2>&1; then " + ctl + " -m fast -w stop 9>&-; fi\n" +
		": > " + shellQuote(filepath.Join(p.root, "encryption-bootstrap.log")) + "\n" +
		": > " + shellQuote(filepath.Join(p.root, "encryption-bootstrap-native.json")) + "\n" +
		ctl + " -l " + shellQuote(filepath.Join(p.root, "encryption-bootstrap.log")) + " -o " + shellQuote(options) + " -w start 9>&-\n" +
		"stage principal-key-setup\n" +
		psql + " -d postgres -f " + shellQuote(filepath.Join(p.root, "encryption-bootstrap.sql")) + " 9>&- >/dev/null\n" +
		"stage template1-extension\n" +
		psql + " -d template1 -c 'CREATE EXTENSION IF NOT EXISTS pg_tde' 9>&- >/dev/null\n" +
		// Locale-specific databases are copied from template0, not template1.
		// Install only pg_tde there, then restore its no-connections guard.
		"stage template0-extension\n" +
		psql + " -d postgres -c 'ALTER DATABASE template0 ALLOW_CONNECTIONS true' 9>&- >/dev/null\n" +
		psql + " -d template0 -c 'CREATE EXTENSION IF NOT EXISTS pg_tde' 9>&- >/dev/null\n" +
		psql + " -d postgres -c 'ALTER DATABASE template0 ALLOW_CONNECTIONS false' 9>&- >/dev/null\n" +
		"stage postmaster-stop\n" +
		ctl + " -m fast -w stop 9>&-\ntrap - EXIT HUP INT TERM\n" +
		encryptionReceiptLockedScript(p)
}

func encryptionToolScript(s pgspec.Spec, p paths, tool string) string {
	script := "#!/bin/sh\nset -eu\numask 077\ntarget=''\ndsn=''\nnext=''\n" +
		"for arg in \"$@\"; do\n" +
		"  if [ \"$next\" = target ]; then target=$arg; next=''; continue; fi\n" +
		"  if [ \"$next\" = dsn ]; then dsn=$arg; next=''; continue; fi\n" +
		"  if [ \"$next\" = value ]; then next=''; continue; fi\n" +
		"  case \"$arg\" in\n" +
		"    --pgdata=*|--target-pgdata=*) target=${arg#*=} ;;\n" +
		"    --pgdata|--target-pgdata|-D) next=target ;;\n" +
		"    --dbname=*) dsn=${arg#*=} ;;\n" +
		"    --dbname|-d) next=dsn ;;\n" +
		"    -D?*) target=${arg#-D} ;;\n" +
		"    -d?*) dsn=${arg#-d} ;;\n"
	if tool == "pg_tde_basebackup" {
		script += "    -F|--format|-i|--incremental|-r|--max-rate|-t|--target|-T|--tablespace-mapping|--waldir|-Z|--compress|-c|--checkpoint|-l|--label|-S|--slot|--manifest-checksums|--sync-method|-h|--host|-p|--port|-s|--status-interval|-U|--username|-X|--wal-method|--xlog-method) next=value ;;\n"
	}
	script += "  esac\n" +
		"done\n" +
		"if [ -n \"$target\" ]; then mkdir -p \"$target\"; cd \"$target\"; fi\n"
	binary := shellQuote(filepath.Join(s.BinDir, tool))
	if tool != "pg_tde_basebackup" {
		return script + "exec " + binary + " \"$@\"\n"
	}
	metadataOptions := " dbname=postgres replication=false"
	if s.ServerCert != nil {
		// Preserve the same member identity as Patroni's replication session.
		value := func(v string) string {
			return "'" + strings.ReplaceAll(strings.ReplaceAll(v, `\`, `\\`), "'", `\'`) + "'"
		}
		metadataOptions += " sslcert=" + value(filepath.Join(p.root, "server.pem")) +
			" sslkey=" + value(filepath.Join(p.root, "server.key")) +
			" sslrootcert=" + value(filepath.Join(p.root, "ca.pem"))
	}
	// The session owns a temporary physical slot as well as the rotation lock:
	// fetched WAL must survive checkpoints throughout even a slow base backup.
	// Session exit drops the slot on success, failure and process-group teardown.
	script += "if [ -z \"$target\" ]; then printf '%s\\n' 'encrypted replica seed failed: missing target' >&2; exit 1; fi\n" +
		// Normalize rather than relying on getopt's ordering of duplicate options.
		"remaining=$#\nwhile [ \"$remaining\" -gt 0 ]; do\n" +
		"  arg=$1; shift; remaining=$((remaining - 1))\n" +
		"  case \"$arg\" in\n" +
		"    -D|--pgdata|-F|--format|-i|--incremental|-r|--max-rate|-t|--target|-T|--tablespace-mapping|--waldir|-Z|--compress|-c|--checkpoint|-l|--label|-S|--slot|--manifest-checksums|--sync-method|-d|--dbname|-h|--host|-p|--port|-s|--status-interval|-U|--username)\n" +
		"      set -- \"$@\" \"$arg\"\n" +
		"      if [ \"$remaining\" -gt 0 ]; then arg=$1; shift; remaining=$((remaining - 1)); set -- \"$@\" \"$arg\"; fi ;;\n" +
		"    -X|--wal-method|--xlog-method)\n" +
		"      if [ \"$remaining\" -eq 0 ]; then printf '%s\\n' 'encrypted seed: missing WAL method' >&2; exit 1; fi\n" +
		"      shift; remaining=$((remaining - 1)) ;;\n" +
		"    -X*|--wal-method=*|--xlog-method=*) ;;\n" +
		"    -E*|--encrypt-wal|--encrypt-wal=*)\n" +
		"      printf '%s\\n' 'encrypted seed requires fetched native WAL, not stream encryption' >&2; exit 1 ;;\n" +
		"    *) set -- \"$@\" \"$arg\" ;;\n" +
		"  esac\n" +
		"done\nset -- \"$@\" --wal-method=fetch\n" +
		encryptionClearPendingScript(p) +
		// Raw native output is private and memory-backed, never emitted to the
		// supervisor or stored on a persistent filesystem.
		"work=$(mktemp -d /dev/shm/karakoram-seed.XXXXXXXX)\nsession=''\n" +
		"trap 'if [ -n \"$session\" ]; then kill \"$session\" 2>/dev/null || :; wait \"$session\" 2>/dev/null || :; fi; rm -rf -- \"$work\"' EXIT HUP INT TERM\n" +
		"mkfifo \"$work/in\"\n" +
		shellQuote(filepath.Join(s.BinDir, "psql")) + " -XqAt -F '|' -v ON_ERROR_STOP=1 --dbname=\"$dsn\"" + shellQuote(metadataOptions) + " < \"$work/in\" > /dev/null 2>\"$work/metadata.log\" &\n" +
		"session=$!\nexec 3>\"$work/in\"\n" +
		"printf '%s\\n' " + shellQuote(fmt.Sprintf("SELECT pg_catalog.pg_advisory_lock_shared(%d);", encryptionBackupLock)) + " " +
		shellQuote("SELECT pg_catalog.pg_create_physical_replication_slot('kk_seed_' || pg_catalog.pg_backend_pid()::text, true, true);") + " \"\\\\o $work/files\" " +
		shellQuote("SELECT name FROM _karakoram.tde_bootstrap_files();") + " '\\o' \"\\\\! touch $work/ready\" >&3\n" +
		"while [ ! -f \"$work/ready\" ]; do\n" +
		"  if ! kill -0 \"$session\" 2>/dev/null; then printf '%s\\n' 'encrypted replica seed failed: metadata session' >&2; exit 1; fi\n" +
		"  sleep 0.05\n" +
		"done\n" +
		// Require native evidence too: fetch reports WAL start/end, but never
		// launches the background WAL receiver used by stream. Text changes on a
		// native upgrade fail closed instead of silently changing seed semantics.
		"if LC_ALL=C " + binary + " \"$@\" --verbose > \"$work/native.log\" 2>&1; then\n" +
		"  :\nelse\n  rc=$?\n" +
		// Classify privately; publish only a fixed retryable category. Remote
		// error text is not authority to terminate the bootstrap operation.
		"  if grep -Eq 'requested WAL segment [0-9A-F]{24} has already been removed' \"$work/native.log\"; then\n" +
		"    printf '%s\\n' 'encrypted replica seed failed: required WAL removed' >&2\n" +
		"  else\n    printf '%s\\n' 'encrypted replica seed failed: pg_basebackup' >&2\n  fi\n  exit \"$rc\"\nfi\n" +
		"if ! grep -q 'write-ahead log start point:' \"$work/native.log\" || ! grep -q 'write-ahead log end point:' \"$work/native.log\" || ! grep -q 'base backup completed' \"$work/native.log\" || grep -q 'background WAL receiver\\|finish streaming' \"$work/native.log\"; then\n" +
		"  printf '%s\\n' 'encrypted replica seed did not verify fetched native WAL; refusing seed completion' >&2; exit 1\n" +
		"fi\nprintf '%s\\n' 'encrypted replica seed verified WAL method: fetch' >&2\n" +
		// Fetch copies the original encrypted WAL and metadata from the native
		// archive. Unlike stream encryption, it needs no destination key preseed.
		// PostgreSQL 18's archive extractor must create pg_tde itself.
		"while IFS= read -r name; do\n" +
		"  case \"$name\" in 1663_keys|1664_providers|wal_keys|keys_version) ;; *) exit 1 ;; esac\n" +
		"  if [ ! -f \"pg_tde/$name\" ]; then printf '%s\\n' 'encrypted replica seed is missing native key metadata' >&2; exit 1; fi\n" +
		"done < \"$work/files\"\n" +
		"exec 3>&-\nif ! wait \"$session\"; then printf '%s\\n' 'encrypted replica seed failed: metadata session' >&2; exit 1; fi\nsession=''\nrm -rf -- \"$work\"\ntrap - EXIT HUP INT TERM\n" +
		encryptionReceiptScript(p)
	return script
}

func (e *Runner) encryptionRoutes(mux *http.ServeMux, n *agent.Node) {
	mux.HandleFunc("POST /v1/postgres/encryption-rotate", func(w http.ResponseWriter, r *http.Request) {
		var request struct{}
		if err := decodeAction(w, r, &request); err != nil {
			http.Error(w, "invalid rotation request", http.StatusBadRequest)
			return
		}
		err := n.WithLock(r.Context(), func(locked *agent.Node) error {
			if locked.Config().Encryption == nil || locked.Encryption() == nil || !locked.Encryption().Ready() {
				return errors.New("encryption locked")
			}
			s, err := decodeSpec(locked.Config())
			if err != nil {
				return err
			}
			c, err := localConnect(r.Context(), s, dataPaths(locked.DataDir()))
			if err != nil {
				return errors.New("database is unavailable")
			}
			defer c.Close(r.Context())
			var recovery bool
			if err = c.QueryRow(r.Context(), "SELECT pg_is_in_recovery()").Scan(&recovery); err != nil || recovery {
				return errors.New("rotation requires the primary")
			}
			busy := false
			activeBackups.Range(func(_, _ any) bool { busy = true; return false })
			if busy {
				return errors.New("key rotation is blocked while a backup is running")
			}
			var lockedBackup bool
			if err = c.QueryRow(r.Context(), "SELECT pg_catalog.pg_try_advisory_lock($1)", encryptionBackupLock).Scan(&lockedBackup); err != nil || !lockedBackup {
				return errors.New("key rotation is blocked while replica seeding is running")
			}
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_, _ = c.Exec(ctx, "SELECT pg_catalog.pg_advisory_unlock($1)", encryptionBackupLock)
			}()
			var nativeBackup bool
			if err = c.QueryRow(r.Context(), "SELECT EXISTS (SELECT FROM pg_catalog.pg_stat_progress_basebackup) OR EXISTS (SELECT FROM pg_catalog.pg_stat_activity WHERE application_name LIKE 'pgBackRest%')").Scan(&nativeBackup); err != nil || nativeBackup {
				return errors.New("key rotation is blocked while a backup is running")
			}
			// Nanosecond names never overwrite keys referenced by older WAL or backups.
			sql := principalSQL(fmt.Sprintf("%s-%d", s.Member, time.Now().UnixNano()))
			if _, err = c.Exec(r.Context(), sql); err != nil {
				return errors.New("principal key rotation failed")
			}
			return nil
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		actionJSON(w, http.StatusOK, pgspec.ActionResponse{OK: true})
	})
}

func initializeEncryption(ctx context.Context, s pgspec.Spec, p paths) error {
	if s.Encryption == nil {
		return nil
	}
	if _, err := os.Stat(filepath.Join(p.root, encryptionBootstrapReceipt)); err == nil {
		unlock, err := lockEncryptionBootstrap(p)
		if err != nil {
			return err
		}
		defer unlock()
		// Receipt publication and cleanup are separate durable steps. Replay
		// cleanup after a crash or a previous unlink/fsync failure.
		return clearEncryptionBootstrapPending(p)
	} else if !os.IsNotExist(err) {
		return err
	}
	if _, err := os.Stat(filepath.Join(p.root, encryptionBootstrapPending)); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	}
	if message, terminal := encryptionBootstrapFailure(p); terminal {
		return errors.New(message)
	}
	if _, err := command(ctx, "/bin/sh", filepath.Join(p.root, "bootstrap-encryption.sh"), "--no-wait"); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 75 {
			return &agent.RetryableApplyError{Err: errors.New("encrypted PostgreSQL bootstrap is in progress")}
		}
		message, terminal := encryptionBootstrapFailure(p)
		if message == "" {
			message = "encrypted PostgreSQL bootstrap failed; category=local-command-error; origin=local-bootstrap"
		}
		if terminal {
			return errors.New(message)
		}
		return &agent.RetryableApplyError{Err: errors.New(message)}
	}
	return nil
}
