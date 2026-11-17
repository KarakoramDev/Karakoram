// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/redact"
	"golang.org/x/sys/unix"
)

// Observe the latest reaped unsuccessful attempt in this configuration epoch.
// Log content is untrusted: it can inform retries, never terminate an operation.
// Retain only fixed signatures and native numeric codes: arbitrary native output
// can contain credentials, signed URLs and server response bodies.
func patroniBootstrapFailure(lines []agentapi.LogLine, process agentapi.ProcessStatus, since time.Time) string {
	if since.IsZero() || process.SupervisorSession == "" || process.Launch == 0 {
		return ""
	}
	var failedLaunch uint64
	var code string
	bytes := 0
	for i := len(lines) - 1; i >= max(0, len(lines)-200); i-- {
		line := lines[i]
		bytes += len(line.Message)
		if bytes > 32<<10 {
			break
		}
		if line.Timestamp.Before(since) || line.Process != "patroni" || (line.Stream != "stderr" && line.Stream != "stdout") || line.SupervisorSession != process.SupervisorSession || line.Launch == 0 || line.Launch > process.Launch || line.ExitCode == nil || *line.ExitCode == 0 {
			continue
		}
		if line.Launch == process.Launch && process.State != "failed" {
			continue
		}
		if failedLaunch == 0 {
			if line.Stream != "stderr" || !strings.Contains(line.Message, "patroni.exceptions.PatroniFatalException: Failed to bootstrap cluster") {
				continue
			}
			failedLaunch = line.Launch
		}
		if line.Launch != failedLaunch {
			continue
		}
		if code == "" {
			if match := backupErrorCode.FindStringSubmatch(line.Message); match != nil {
				code = match[1]
			}
		}
	}
	if failedLaunch == 0 {
		return ""
	}
	message := "PatroniFatalException: Failed to bootstrap cluster"
	if code != "" {
		message += "; pgBackRest error [" + code + "]"
		if code == "032" {
			message += ": invalid option/configuration value"
		}
	}
	return message
}

// Only the agent-rendered bootstrap script publishes this receipt. Never infer
// deterministic failure from log text: remote responses can spoof native codes.
func bootstrapRestoreFailed(p paths, process agentapi.ProcessStatus, since time.Time) bool {
	if process.State != "failed" || process.StartedAt == nil || process.ExitCode == nil || *process.ExitCode == 0 || process.SupervisorSession == "" || process.Launch == 0 || since.IsZero() {
		return false
	}
	fd, err := unix.Open(filepath.Join(p.root, "bootstrap-restore-error.json"), unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return false
	}
	f := os.NewFile(uintptr(fd), "bootstrap-restore-error.json")
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 128 || info.ModTime().Before(*process.StartedAt) || info.ModTime().Before(since) {
		return false
	}
	data, err := io.ReadAll(io.LimitReader(f, 129))
	if err != nil || len(data) > 128 {
		return false
	}
	var receipt struct {
		ExitCode int `json:"exitCode"`
	}
	return json.Unmarshal(data, &receipt) == nil && receipt.ExitCode == 32
}

// Patroni stays alive while retrying replica creation. A wrapper failure record
// scopes the preceding native error to its launch, but never proves termination
// is safe: network, authentication and primary availability can all recover.
func patroniSeedFailure(lines []agentapi.LogLine, process agentapi.ProcessStatus, since time.Time) string {
	if since.IsZero() || process.SupervisorSession == "" || process.Launch == 0 {
		return ""
	}
	var launch uint64
	var message string
	bytes := 0
	for i := len(lines) - 1; i >= max(0, len(lines)-200); i-- {
		line := lines[i]
		bytes += len(line.Message)
		if bytes > 32<<10 {
			break
		}
		if line.Timestamp.Before(since) || line.Process != "patroni" || line.Stream != "stderr" || line.SupervisorSession != process.SupervisorSession || line.Launch == 0 || line.Launch > process.Launch {
			continue
		}
		if launch == 0 {
			switch line.Message {
			case "encrypted replica seed failed: metadata session", "encrypted replica seed failed: pg_basebackup", "encrypted replica seed did not verify fetched native WAL; refusing seed completion":
				launch, message = line.Launch, line.Message
			}
			continue
		}
		if line.Launch != launch || strings.HasPrefix(line.Message, "encrypted replica seed ") {
			break
		}
		source, _, _ := strings.Cut(line.Message, ":")
		native := source == "psql" || source == "psql.bin" || source == "pg_basebackup" || source == "pg_basebackup.bin" || source == "pg_tde_basebackup" || source == "pg_tde_basebackup.bin"
		if native && strings.Contains(line.Message, ": error:") || strings.HasPrefix(line.Message, "ERROR:") || strings.HasPrefix(line.Message, "FATAL:") {
			fields := strings.Fields(redact.Diagnostic(line.Message))
			for i, field := range fields {
				if strings.Contains(field, "://") {
					fields[i] = "[redacted URL]"
				}
			}
			detail := strings.Join(fields, " ")
			if len(detail) > 384 {
				detail = detail[:384] + "..."
			}
			return message + "; " + detail
		}
	}
	return message
}
