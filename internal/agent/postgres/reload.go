// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

func postgresProcess(s pgspec.Spec, p paths) agent.ProcessSpec {
	return agent.ProcessSpec{Binary: filepath.Join(s.BinDir, "postgres"), Args: []string{"-D", p.pgdata, "-c", "config_file=" + filepath.Join(p.root, "postgresql.conf")}, Dir: p.pgdata, StopSignal: syscall.SIGINT}
}
func singleReloadChanged(changed []string) bool {
	for _, name := range []string{"postgresql.conf", "pg_hba.conf", "pg_ident.conf", "server.pem", "server.key", "ca.pem"} {
		if slices.Contains(changed, name) {
			return true
		}
	}
	return false
}

// errPatroniReloadDeferred marks a pull inside this member's own first
// initialization, between initdb and post_bootstrap.
var errPatroniReloadDeferred = errors.New("configuration reload deferred until Patroni starts post_bootstrap of this member's first initialization")

// deferPatroniReload refuses, as retryable, to signal or patch Patroni while it
// may be starting this member's first postmaster. On SIGHUP, Patroni's main
// loop rewrites PGDATA/postgresql.conf in place (truncate, then write), also
// while its bootstrap thread starts the first postmaster from that file after
// initdb. A postmaster that reads the truncated file runs on built-in defaults
// (socket directory, listen address), so Patroni cannot reach it, removes the
// initialize key and abandons the data directory, and the initdb attempt
// receipt refuses a second initialization.
//
// initializing reports that this apply rendered first-initialization
// authorization for the pending initialization (revokeRecordedInitDB). Defer
// while that initialization is pending and the DCS is still uninitialized: a
// Patroni that restarted inside the window adopts the data directory instead
// of running post_bootstrap and publishes the system identifier, so nothing is
// starting any more and deferring would never end. Also defer when
// post_bootstrap started during this apply: the retry revokes the authorization,
// which rewrites the initdb guard, so it signals Patroni with every change
// published meanwhile. A SIGHUP sent just before initdb starts can still be
// handled by Patroni's next loop while it starts the first postmaster.
func deferPatroniReload(ctx context.Context, s pgspec.Spec, p paths, initializing bool) error {
	if s.Role != pgspec.RoleData || !usesPatroni(s) || s.Bootstrap == nil || s.Bootstrap.Method == "restore" {
		return nil
	}
	deferred := &agent.RetryableApplyError{Err: errPatroniReloadDeferred, MaxDelay: time.Second}
	if _, err := os.Stat(filepath.Join(p.pgdata, "PG_VERSION")); os.IsNotExist(err) {
		// Nothing initialized, or Patroni moved a failed attempt away.
		return nil
	} else if err != nil {
		return err
	}
	pending, err := patroniInitializationPending(p)
	if err != nil {
		return err
	}
	if !pending {
		if initializing {
			return deferred
		}
		return nil
	}
	if uninitialized, err := dcsUninitialized(ctx, s); err != nil || uninitialized {
		return deferred
	}
	return nil
}

// reloadPatroniConfig uses local process control before making verified HTTPS
// requests: Patroni may still be serving an expired identity from its old context.
func reloadPatroniConfig(changed []string, signal, patch func() error) error {
	if len(changed) > 0 {
		if err := signal(); err != nil {
			return err
		}
	}
	return patch()
}

// pg_file_settings parses the current files even before an asynchronous SIGHUP
// has finished. PostgreSQL itself validates and normalizes GUC units and values;
// an overridden entry has no error and must not trigger a restart. Also account
// for a removed postmaster setting that must return to its boot default.
const singleRestartRequiredSQL = `WITH file_settings AS MATERIALIZED (
 SELECT name,applied,error FROM pg_catalog.pg_file_settings
)
SELECT EXISTS (
 SELECT 1 FROM file_settings f JOIN pg_catalog.pg_settings s USING(name)
 WHERE s.context='postmaster' AND NOT f.applied AND f.error IS NOT NULL
) OR EXISTS (
 SELECT 1 FROM pg_catalog.pg_settings s WHERE s.context='postmaster' AND (
 s.pending_restart OR (
 s.source='configuration file' AND s.setting IS DISTINCT FROM s.boot_val
 AND NOT EXISTS (SELECT 1 FROM file_settings f WHERE f.name=s.name)
 ))
)`

func reloadSingle(ctx context.Context, s pgspec.Spec, p paths) (bool, error) {
	if _, err := command(ctx, filepath.Join(s.BinDir, "pg_ctl"), "reload", "-D", p.pgdata); err != nil {
		return false, errors.New("PostgreSQL configuration reload failed")
	}
	connection, err := localConnect(ctx, s, p)
	if err != nil {
		return false, errors.New("cannot inspect PostgreSQL restart requirements")
	}
	defer connection.Close(ctx)
	var restart bool
	if err = connection.QueryRow(ctx, singleRestartRequiredSQL).Scan(&restart); err != nil {
		return false, errors.New("cannot inspect PostgreSQL restart requirements")
	}
	return restart, nil
}

// SupportsCertificateReloadOnly is advertised on the generic agent API, whose
// identity is independent of the invalid native certificate being replaced.
func (*Runner) SupportsCertificateReloadOnly() bool { return true }

// applyCertificateReload bypasses rendering, rollout, SQL restart inspection,
// and supervisor start/restart actions. A pending postmaster change remains
// pending; PostgreSQL's SIGHUP only reloads settings that support reload.
func (e *Runner) applyCertificateReload(ctx context.Context, n *agent.Node, c agentapi.MemberConfig) ([]string, error) {
	s, err := decodeSpec(c)
	if err != nil {
		return nil, err
	}
	if s.Role != pgspec.RoleData || s.ServerCert == nil {
		return nil, errors.New("certificate-only reload requires a data member identity")
	}
	states, maintenance := n.Snapshot()
	process := "postgres"
	if s.Topology == pgspec.TopologyHA {
		process = "patroni"
	}
	if maintenance || c.Maintenance || n.Stopped(process) {
		return nil, errors.New("certificate-only reload is blocked by member maintenance or stop control")
	}
	p := dataPaths(n.DataDir())
	changed := []string{}
	for _, file := range []renderedFile{{"ca.pem", s.CAPEM, false}, {"server.pem", s.ServerCert.CertPEM, false}, {"server.key", s.ServerCert.KeyPEM, false}} {
		if unchangedFile(filepath.Join(p.root, file.name), file.content, 0600) {
			continue
		}
		if err := n.WriteFile(filepath.Join("postgres", file.name), []byte(file.content), 0600); err != nil {
			return nil, err
		}
		changed = append(changed, file.name)
	}
	// Retry the signal even when files already match: a previous publication
	// may have persisted its files before losing the reload response.
	if states[process].PID != 0 {
		if process == "patroni" {
			if err := deferPatroniReload(ctx, s, p, false); err != nil {
				return nil, err
			}
		}
		if err := n.Signal(process, syscall.SIGHUP); err != nil {
			return nil, err
		}
	}
	e.mu.Lock()
	e.current.CAPEM, e.current.ServerCert = s.CAPEM, s.ServerCert
	e.mu.Unlock()
	return changed, nil
}
