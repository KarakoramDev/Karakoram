// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package postgres

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

const missingDataMessage = "PostgreSQL data is missing from a previously initialized member; restore a validated backup into this cluster; automatic empty initialization is disabled"

func initializationRecorded(p paths) (bool, error) {
	_, err := os.Stat(filepath.Join(p.root, "initialized.json"))
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}

// The receipt lives outside PGDATA. It is also written before running initdb:
// an interrupted first initialization must not authorize a second identity.
func recordInitialization(p paths) error {
	recorded, err := initializationRecorded(p)
	if err != nil || recorded {
		return err
	}
	return durableJSON(filepath.Join(p.root, "initialized.json"), true)
}

// Patroni can restart using cached YAML without another Runner.Apply. Consume
// authorization at its native initdb execution boundary, not at post_bootstrap.
// Keep this attempt receipt separate from initialized.json: bootstrap-roles.sh
// publishes that completion receipt when Patroni starts post_bootstrap, and
// later pulls then remove the bootstrap stanza. A failed or interrupted attempt
// is never retried empty.
func renderInitDBGuard(s pgspec.Spec, p paths) string {
	header := "#!/bin/sh\nset -eu\numask 077\n"
	refuse := "printf '%s\\n' " + shellQuote(missingDataMessage) + " >&2\nexit 1\n"
	if s.Bootstrap == nil || s.Bootstrap.Method != "initdb" || !s.Bootstrap.AllowInitDB || s.Bootstrap.SeedMember != "" && s.Bootstrap.SeedMember != s.Member {
		return header + refuse
	}
	initialized := shellQuote(filepath.Join(p.root, "initialized.json"))
	attempt := shellQuote(filepath.Join(p.root, "initdb-attempt.json"))
	finish := "exec " + shellQuote(filepath.Join(s.BinDir, "initdb")) + " \"$@\"\n"
	if s.Encryption != nil {
		pending := shellQuote(filepath.Join(p.root, encryptionBootstrapPending))
		header += encryptionLockScript(p) +
			"if [ -e " + shellQuote(filepath.Join(p.root, encryptionBootstrapReceipt)) + " ] || [ -e " + pending + " ]; then\n" + refuse + "fi\n"
		finish = "printf 'true\\n' > " + pending + "\nsync " + pending + "\nsync " + shellQuote(p.root) + "\n" +
			shellQuote(filepath.Join(s.BinDir, "initdb")) + " \"$@\" 9>&-\n" +
			// The script reacquires the lock and rechecks provenance before SQL.
			"flock -u 9\nexec 9>&-\nexec " + shellQuote(filepath.Join(p.root, "bootstrap-encryption.sh")) + "\n"
	}
	return header +
		"if [ -e " + initialized + " ] || [ -L " + initialized + " ]; then\n" + refuse + "fi\n" +
		// Noclobber creates the receipt exclusively, including across competing
		// native invocations. Never remove it on command or fsync failure.
		"if ! (set -C; printf 'true\\n' > " + attempt + "); then\n" + refuse + "fi\n" +
		"sync " + attempt + "\nsync " + shellQuote(p.root) + "\n" +
		finish
}

// patroniInitializationPending reports this member's own first initialization
// between the guarded initdb and post_bootstrap. Patroni rereads the bootstrap
// section from its reloaded configuration to start post_bootstrap, so existing
// PG_VERSION is not completion evidence until bootstrap-roles.sh has published
// initialized.json. The attempt receipt already refuses any second initdb.
func patroniInitializationPending(p paths) (bool, error) {
	recorded, err := initializationRecorded(p)
	if err != nil || recorded {
		return false, err
	}
	_, err = os.Stat(filepath.Join(p.root, "initdb-attempt.json"))
	if os.IsNotExist(err) {
		return false, nil
	}
	return err == nil, err
}

// revokeRecordedInitDB renders a member with recorded initialization without
// first-initialization authorization, which also drops Patroni's bootstrap
// stanza. Patroni still reads that stanza to start a pending post_bootstrap, so
// this member's own initialization is recorded only by post_bootstrap itself.
// It reports whether it kept the authorization for that pending initialization.
func revokeRecordedInitDB(s pgspec.Spec, renderSpec *pgspec.Spec, p paths) (bool, error) {
	if s.Role != pgspec.RoleData || !usesPatroni(s) || s.Bootstrap == nil || s.Bootstrap.Method == "restore" {
		return false, nil
	}
	initializing := false
	if _, err := os.Stat(filepath.Join(p.pgdata, "PG_VERSION")); err == nil {
		// PG_VERSION adopts cloned or retained data, but not this member's
		// own initialization before Patroni has started post_bootstrap.
		if initializing, err = patroniInitializationPending(p); err != nil {
			return false, err
		}
		if !initializing {
			if err = recordInitialization(p); err != nil {
				return false, err
			}
		}
	} else if !os.IsNotExist(err) {
		return false, err
	}
	recorded, err := initializationRecorded(p)
	if err != nil || !recorded {
		return initializing, err
	}
	bootstrap := *renderSpec.Bootstrap
	bootstrap.AllowInitDB = false
	renderSpec.Bootstrap = &bootstrap
	return false, nil
}

func dataRecoveryRequired(s pgspec.Spec, p paths) bool {
	if s.Role != pgspec.RoleData || s.Topology != pgspec.TopologySingle {
		return false
	}
	if _, err := os.Stat(filepath.Join(p.pgdata, "PG_VERSION")); !os.IsNotExist(err) {
		return false
	}
	if s.Bootstrap != nil && s.Bootstrap.Method == "restore" {
		raw, err := os.ReadFile(filepath.Join(p.root, "bootstrap-generation.json"))
		var generation *int
		return err == nil && json.Unmarshal(raw, &generation) == nil && generation != nil && *generation == s.Bootstrap.Generation
	}
	recorded, err := initializationRecorded(p)
	return err != nil || recorded || s.Bootstrap == nil || !s.Bootstrap.AllowInitDB
}

func guardInitialization(s pgspec.Spec, p paths) error {
	recorded, err := initializationRecorded(p)
	if err != nil {
		return err
	}
	if recorded || s.Bootstrap == nil || !s.Bootstrap.AllowInitDB {
		return errors.New(missingDataMessage)
	}
	return recordInitialization(p)
}

func dataMissing(s pgspec.Spec, p paths) bool {
	if s.Role != pgspec.RoleData {
		return false
	}
	_, err := os.Stat(filepath.Join(p.pgdata, "PG_VERSION"))
	return os.IsNotExist(err)
}
