// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	"github.com/KarakoramDev/Karakoram/internal/redact"
)

var encryptedServerOptions = [...]string{
	"default_table_encryption", "table_encryption_privilege_check",
	"innodb_redo_log_encrypt", "innodb_undo_log_encrypt", "binlog_encryption",
	"innodb_temp_tablespace_encrypt", "encrypt_tmp_files", "innodb_encrypt_online_alter_logs",
	// Chosen at initialization, but every later startup must retain the same
	// setting or InnoDB rejects the encrypted system tablespace (MY-011825).
	"innodb_sys_tablespace_encrypt",
}

func keyringConfigPath(s myspec.Spec) string {
	return filepath.Join(s.ServerDir, "lib", "plugin", "component_keyring_vault.cnf")
}

func keyringBackupArgs(s myspec.Spec) []string {
	if !s.Encrypted {
		return nil
	}
	return []string{"--component-keyring-config=" + keyringConfigPath(s), "--xtrabackup-plugin-dir=" + filepath.Join(s.XtraBackupDir, "lib", "plugin")}
}

// Each installed version has its own manifest and component configuration. The
// artifact directory is container-local, unlike the copied/restored data volume.
// A full global manifest also works during --initialize (local datadir files
// make initialization reject the nonempty directory). Never share this directory
// between members: its configuration contains the member's per-unlock token.
func prepareKeyring(n *agent.Node, s myspec.Spec) error {
	if !s.Encrypted || s.Role != myspec.RoleData {
		return nil
	}
	runtime := n.Encryption()
	if runtime == nil || !runtime.Ready() {
		return errors.New("encryption locked")
	}
	if !strings.HasPrefix(runtime.BrokerURL(), "https://") {
		return errors.New("key broker requires HTTPS")
	}
	return writeKeyringConfig(s, runtime.BrokerURL(), runtime.CAFile(), runtime.Token())
}

func writeKeyringConfig(s myspec.Spec, url, ca, token string) error {
	config, err := json.Marshal(map[string]string{
		"vault_url": url, "vault_ca": ca, "token": token,
		"secret_mount_point": encryption.BrokerMount, "secret_mount_point_version": "2",
	})
	if err != nil {
		return errors.New("keyring configuration unavailable")
	}
	defer encryption.Zero(config)
	if err := durableText(keyringConfigPath(s), string(config)); err != nil {
		return errors.New("keyring configuration write failed")
	}
	if err := durableText(filepath.Join(s.ServerDir, "bin", "mysqld.my"), `{"components":"file://component_keyring_vault"}`); err != nil {
		return errors.New("keyring manifest write failed")
	}
	if s.Galera != nil {
		// The pinned minimal PXC artifact puts components one level deeper than
		// its own SST script's --xtrabackup-plugin-dir. Keep upstream scripts intact.
		lib := filepath.Join(s.ServerDir, "bin", "pxc_extra", "pxb-8.4", "lib")
		link := filepath.Join(lib, "plugin")
		if _, err := os.Stat(link); os.IsNotExist(err) {
			if err := os.Symlink("xtrabackup/plugin", link); err != nil && !os.IsExist(err) {
				return errors.New("SST keyring plugin preparation failed")
			}
		} else if err != nil {
			return errors.New("SST keyring plugin unavailable")
		}
	}
	return nil
}

func (e *Runner) encryptionRoutes(mux *http.ServeMux, n *agent.Node) {
	mux.HandleFunc("POST /v1/mysql/"+myspec.ActionRotateEncryption, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		var request myspec.EncryptionRotationRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "invalid rotation request", http.StatusBadRequest)
			return
		}
		var response myspec.EncryptionRotationResponse
		err := n.WithLock(r.Context(), func(n *agent.Node) error {
			s, _ := e.state()
			if !s.Encrypted || s.Role != myspec.RoleData || n.Encryption() == nil || !n.Encryption().Ready() {
				return errors.New("encryption unavailable")
			}
			db, err := e.LocalAccessDB(r.Context())
			if err != nil {
				return err
			}
			response, err = rotateEncryptionKeys(r.Context(), db, s, request)
			return err
		})
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(agentapi.ErrorResponse{Error: rotationDiagnostic(err)})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	})
}

func encryptionRotationStatements(s myspec.Spec) []string {
	statements := []string{"ALTER INSTANCE ROTATE INNODB MASTER KEY", "ALTER INSTANCE ROTATE BINLOG MASTER KEY"}
	if s.Galera != nil {
		// https://docs.percona.com/percona-xtradb-cluster/8.4/gcache-write-set-cache-encryption.html
		statements = append(statements, "ALTER INSTANCE ROTATE GCACHE MASTER KEY")
	}
	return statements
}

// Session switches must share the connection with every rotation statement.
// GR's InnoDB rotation is replicated from the primary; binlog keys are local
// and can be rotated without lifting the secondary's super_read_only fence.
func rotateEncryptionKeys(ctx context.Context, db *sql.DB, s myspec.Spec, request myspec.EncryptionRotationRequest) (response myspec.EncryptionRotationResponse, err error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return response, err
	}
	defer conn.Close()
	if err = conn.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&response.ServerUUID); err != nil {
		return response, err
	}
	if request.ExpectedServerUUID != "" && request.ExpectedServerUUID != response.ServerUUID {
		return response, fmt.Errorf("rotation server identity changed: expected %s, got %s; InnoDB rotation not executed", request.ExpectedServerUUID, response.ServerUUID)
	}
	if request.BarrierGTID != "" {
		if s.GroupReplication == nil {
			return response, errors.New("rotation barrier requires group replication")
		}
		waitCtx, cancel := context.WithTimeout(ctx, 35*time.Second)
		defer cancel()
		var timedOut int
		if err = conn.QueryRowContext(waitCtx, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, 30)", request.BarrierGTID).Scan(&timedOut); err != nil {
			return response, fmt.Errorf("rotation GTID barrier wait failed: %w", err)
		}
		var number int
		var message string
		err = conn.QueryRowContext(ctx, "SELECT LAST_ERROR_NUMBER,LAST_ERROR_MESSAGE FROM performance_schema.replication_applier_status_by_worker WHERE CHANNEL_NAME='group_replication_applier' AND LAST_ERROR_NUMBER<>0 LIMIT 1").Scan(&number, &message)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return response, fmt.Errorf("rotation applier health unavailable: %w", err)
		}
		if err == nil {
			return response, fmt.Errorf("rotation applier worker error %d: %s", number, message)
		}
		if timedOut != 0 {
			return response, errors.New("rotation GTID barrier timed out: member has not applied primary rotation")
		}
		return response, nil
	}
	if s.Galera != nil {
		var enabled bool
		if err = conn.QueryRowContext(ctx, "SELECT @@SESSION.wsrep_on").Scan(&enabled); err != nil {
			return response, err
		}
		if _, err = conn.ExecContext(ctx, "SET SESSION wsrep_on=OFF"); err != nil {
			return response, err
		}
		defer func() {
			restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			value := "OFF"
			if enabled {
				value = "ON"
			}
			if _, restoreErr := conn.ExecContext(restoreCtx, "SET SESSION wsrep_on="+value); restoreErr != nil {
				err = errors.Join(err, fmt.Errorf("restore wsrep_on: %w", restoreErr))
				// Never return a replication-disabled connection to the pool.
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}()
	}
	statements := encryptionRotationStatements(s)
	if s.GroupReplication != nil {
		if request.ExpectedServerUUID == "" {
			return response, errors.New("group rotation requires designated server identity")
		}
		if request.RotateInnoDB {
			var role string
			if err = conn.QueryRowContext(ctx, "SELECT MEMBER_ROLE FROM performance_schema.replication_group_members WHERE MEMBER_ID=@@server_uuid AND MEMBER_STATE='ONLINE'").Scan(&role); err != nil {
				return response, fmt.Errorf("designated InnoDB executor is not an ONLINE PRIMARY; rotation not executed: %w", err)
			}
			if role != "PRIMARY" {
				return response, fmt.Errorf("designated InnoDB executor %s is %s, not PRIMARY; rotation not executed", response.ServerUUID, role)
			}
		} else {
			statements = statements[1:]
		}
	}
	for i, statement := range statements {
		if _, err = conn.ExecContext(ctx, statement); err != nil {
			return response, fmt.Errorf("%s (server %s, InnoDB executed=%t): %w", statement, response.ServerUUID, response.InnoDBRotated, err)
		}
		if i == 0 && (s.GroupReplication == nil || request.RotateInnoDB) {
			response.InnoDBRotated = true
			if s.GroupReplication != nil {
				if err = conn.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&response.GTIDExecuted); err != nil {
					return response, fmt.Errorf("InnoDB rotated but primary GTID barrier unavailable: %w", err)
				}
				if response.GTIDExecuted == "" {
					return response, errors.New("InnoDB rotated but primary GTID barrier is empty")
				}
			}
		}
	}
	return response, nil
}

func rotationDiagnostic(err error) string {
	message := redact.Diagnostic(err.Error())
	if len(message) > 768 {
		message = message[:768]
	}
	return message
}
