// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/KarakoramDev/Karakoram/internal/redact"
	"golang.org/x/sys/unix"
)

const encryptionDiagnosticLimit = 4096

var bootstrapURL = regexp.MustCompile(`(?i)[a-z][a-z0-9+.-]*://[^\s<>]+`)

// Read only regular, owner-local diagnostic files, never symlinks or pipes.
// Read a complete bounded suffix before redacting, then cap the public message.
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

func encryptionBootstrapDiagnostic(text string) string {
	// Omit URLs entirely: pg_tde can print broker response endpoints and queries.
	text = redact.Diagnostic(bootstrapURL.ReplaceAllString(text, "[redacted URL]"))
	if len(text) > encryptionDiagnosticLimit {
		text = text[:encryptionDiagnosticLimit-3] + "..."
	}
	return text
}

func encryptionBootstrapFailure(p paths) (string, bool) {
	if _, err := os.Stat(filepath.Join(p.root, encryptionBootstrapReceipt)); err == nil {
		return "", false
	}
	code := encryptionBootstrapTail(p, "encryption-bootstrap.exit", 16)
	completed := code != "" && code != "0"
	stage := encryptionBootstrapTail(p, "encryption-bootstrap.stage", 128)
	switch stage {
	case "postmaster-start", "principal-key-setup", "template1-extension", "template0-extension", "postmaster-stop":
	default:
		return "", false
	}
	stderr := encryptionBootstrapTail(p, "encryption-bootstrap.stderr", 16<<10)
	// Classify structured postmaster SQLSTATEs, never stderr or remote response text.
	// 42883/ParseFuncOrColumn proves the local SQL parser could not resolve an API.
	// The same configured extension cannot repair that on a later broker retry.
	terminal := false
	native := ""
	for _, line := range strings.Split(encryptionBootstrapTail(p, "encryption-bootstrap-native.json", 16<<10), "\n") {
		var record struct {
			State    string `json:"state_code"`
			Severity string `json:"error_severity"`
			Message  string `json:"message"`
			Function string `json:"func_name"`
		}
		if json.Unmarshal([]byte(line), &record) != nil || record.Severity != "ERROR" && record.Severity != "FATAL" {
			continue
		}
		native += "; SQLSTATE " + record.State + ": " + record.Message
		if completed && stage == "principal-key-setup" && record.State == "42883" && record.Function == "ParseFuncOrColumn" && strings.HasPrefix(record.Message, "function pg_tde_") {
			terminal = true
		}
	}
	message := "encrypted PostgreSQL bootstrap failed at " + stage
	if !completed {
		message = "encrypted PostgreSQL bootstrap pending at " + stage
	}
	message += bootstrapDiagnosticPart(native, 1200)
	if stderr != "" {
		message += ": " + bootstrapDiagnosticPart(stderr, 1600)
	}
	if log := encryptionBootstrapTail(p, "encryption-bootstrap.log", 8<<10); log != "" {
		message += "; private postmaster: " + bootstrapDiagnosticPart(log, 1000)
	}
	return encryptionBootstrapDiagnostic(message), terminal
}

func bootstrapDiagnosticPart(text string, limit int) string {
	text = encryptionBootstrapDiagnostic(text)
	if len(text) > limit {
		text = text[:limit-3] + "..."
	}
	return text
}
