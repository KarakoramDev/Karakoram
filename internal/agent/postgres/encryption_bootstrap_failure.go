// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"golang.org/x/sys/unix"
)

const encryptionDiagnosticLimit = 4096

const encryptionBootstrapDiagnosticFile = "encryption-bootstrap-diagnostic.json"

var bootstrapSQLState = regexp.MustCompile(`^[0-9A-Z]{5}$`)

// No native message, detail, context, stderr or log text crosses this boundary.
// Even a PostgreSQL primary error can contain a broker response or credentials.
type bootstrapDiagnostic struct {
	Stage      string `json:"stage"`
	Completed  bool   `json:"completed"`
	State      string `json:"sqlstate,omitempty"`
	Severity   string `json:"severity,omitempty"`
	MissingAPI bool   `json:"missing_api,omitempty"`
}

var encryptionBootstrapObsoleteFiles = []string{
	"encryption-bootstrap.stage", "encryption-bootstrap.exit",
	"encryption-bootstrap.stderr", "encryption-bootstrap.log",
	"encryption-bootstrap-native.json", encryptionBootstrapDiagnosticFile,
	"encryption-bootstrap-terminal.json",
}

// Read only regular, owner-local diagnostic files, never symlinks or pipes.
// Native text is read only for classification, never for publication.
func encryptionBootstrapTail(p paths, name string, limit int64) string {
	fd, err := unix.Open(filepath.Join(p.root, name), unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return ""
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || !postgresFileOwned(info) {
		return ""
	}
	start := max(int64(0), info.Size()-limit)
	if _, err = f.Seek(start, io.SeekStart); err != nil {
		return ""
	}
	data, err := io.ReadAll(io.LimitReader(f, limit))
	if err != nil {
		return ""
	}
	// A truncated first line may have lost its credential label.
	if start > 0 {
		if at := strings.IndexByte(string(data), '\n'); at >= 0 {
			data = data[at+1:]
		} else {
			return ""
		}
	}
	return strings.TrimSpace(string(data))
}

func encryptionBootstrapFailure(p paths) (string, bool) {
	// Patroni can run the wrapper outside the node's apply lock. Never classify
	// or remove logs while that wrapper or a physical seed owns this lock.
	lock, err := os.OpenFile(filepath.Join(p.root, encryptionBootstrapLock), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return "", false
	}
	defer lock.Close()
	locked := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB) == nil
	if locked {
		defer unix.Flock(int(lock.Fd()), unix.LOCK_UN)
	}
	if _, err := os.Stat(filepath.Join(p.root, encryptionBootstrapReceipt)); err == nil {
		if locked {
			// A receipt can survive a crash before the cleanup that follows it.
			// Keep retrying cleanup on observations; never read completed logs.
			_ = clearEncryptionBootstrapPending(p)
		}
		return "", false
	}
	if _, err := os.Stat(filepath.Join(p.root, encryptionBootstrapPending)); err != nil {
		return "", false
	}
	var diagnostic bootstrapDiagnostic
	if locked {
		_ = json.Unmarshal([]byte(encryptionBootstrapTail(p, encryptionBootstrapDiagnosticFile, 4096)), &diagnostic)
	}
	stage := encryptionBootstrapTail(p, "encryption-bootstrap.stage", 128)
	if stage != "" {
		diagnostic.Stage = stage
		code := encryptionBootstrapTail(p, "encryption-bootstrap.exit", 16)
		if code == "" || !locked {
			// A new attempt cleared its exit/record before starting. Do not
			// carry the previous attempt's SQLSTATE or terminal classification.
			diagnostic = bootstrapDiagnostic{Stage: stage}
		}
		diagnostic.Completed = locked && code != "" && code != "0"
		if diagnostic.Completed {
			for _, line := range strings.Split(encryptionBootstrapTail(p, "encryption-bootstrap-native.json", 16<<10), "\n") {
				var record struct {
					State    string `json:"state_code"`
					Severity string `json:"error_severity"`
					Message  string `json:"message"`
					Function string `json:"func_name"`
				}
				if json.Unmarshal([]byte(line), &record) != nil || !bootstrapSQLState.MatchString(record.State) || record.Severity != "ERROR" && record.Severity != "FATAL" {
					continue
				}
				diagnostic.State, diagnostic.Severity = record.State, record.Severity
				if stage == "principal-key-setup" && record.State == "42883" && record.Function == "ParseFuncOrColumn" && strings.HasPrefix(record.Message, "function pg_tde_") {
					diagnostic.MissingAPI = true
					break
				}
			}
		}
	}
	switch diagnostic.Stage {
	case "postmaster-start", "principal-key-setup", "template1-extension", "template0-extension", "postmaster-stop":
	default:
		return "", false
	}
	if diagnostic.Completed {
		// Persist only allowlisted fields before removing all raw output. Failed
		// persistence must not leave credentials in the original files either.
		_ = durableJSON(filepath.Join(p.root, encryptionBootstrapDiagnosticFile), diagnostic)
		for _, name := range []string{"encryption-bootstrap.stderr", "encryption-bootstrap.log", "encryption-bootstrap-native.json"} {
			_ = os.Remove(filepath.Join(p.root, name))
		}
	}
	return publishBootstrapDiagnostic(diagnostic)
}

// Publish fixed, locally selected fields only. Unstructured native seed output
// cannot supply trusted SQLSTATE/severity fields and is deliberately omitted.
func publishBootstrapDiagnostic(diagnostic bootstrapDiagnostic) (string, bool) {
	status, category, origin := "pending", "bootstrap-in-progress", "local-bootstrap"
	seed := true
	switch diagnostic.Stage {
	case "replica-metadata":
		category = "metadata-session-error"
	case "replica-basebackup":
		category = "basebackup-error"
	case "replica-wal-removed":
		category = "required-wal-removed"
	case "replica-wal-verification":
		category = "fetched-wal-proof-missing"
	case "replica-key-metadata":
		category = "native-key-metadata-missing"
	case "replica-target":
		category = "seed-target-missing"
	case "postmaster-start", "principal-key-setup", "template1-extension", "template0-extension", "postmaster-stop":
		seed = false
	default:
		return "", false
	}
	terminal := !seed && diagnostic.Completed && diagnostic.Stage == "principal-key-setup" && diagnostic.State == "42883" && diagnostic.MissingAPI
	if seed {
		status, origin = "failed", "local-seed-wrapper"
		diagnostic.State, diagnostic.Severity = "", ""
	} else if diagnostic.Completed {
		status, category = "failed", "native-bootstrap-error"
	}
	if terminal {
		category, origin = "required-pg_tde-api-unavailable", "local-ParseFuncOrColumn"
	}
	message := fmt.Sprintf("encrypted PostgreSQL bootstrap %s at %s; category=%s; origin=%s", status, diagnostic.Stage, category, origin)
	if bootstrapSQLState.MatchString(diagnostic.State) && (diagnostic.Severity == "ERROR" || diagnostic.Severity == "FATAL") {
		message += "; SQLSTATE " + diagnostic.State + "; severity=" + diagnostic.Severity
	}
	return message, terminal
}
