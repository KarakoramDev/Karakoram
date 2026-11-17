// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/agent"
)

func TestEncryptionBootstrapReceiptCleanupReplay(t *testing.T) {
	for _, mode := range []string{"status", "apply", "wrapper"} {
		for _, pending := range []bool{false, true} {
			t.Run(mode+"/"+map[bool]string{false: "no-pending", true: "pending"}[pending], func(t *testing.T) {
				p := dataPaths(t.TempDir())
				if err := os.MkdirAll(p.root, 0700); err != nil {
					t.Fatal(err)
				}
				if err := durableJSON(filepath.Join(p.root, encryptionBootstrapReceipt), true); err != nil {
					t.Fatal(err)
				}
				for _, name := range encryptionBootstrapObsoleteFiles {
					if err := os.WriteFile(filepath.Join(p.root, name), []byte("private-bootstrap-output"), 0600); err != nil {
						t.Fatal(err)
					}
				}
				if pending {
					if err := durableJSON(filepath.Join(p.root, encryptionBootstrapPending), true); err != nil {
						t.Fatal(err)
					}
				}
				run := func() {
					t.Helper()
					switch mode {
					case "status":
						if message, terminal := encryptionBootstrapFailure(p); message != "" || terminal {
							t.Fatalf("completed bootstrap reported failure: %q %v", message, terminal)
						}
					case "apply":
						if err := initializeEncryption(t.Context(), encryptedSpec(), p); err != nil {
							t.Fatal(err)
						}
					case "wrapper":
						if out, err := exec.CommandContext(t.Context(), "/bin/sh", "-c", encryptionBootstrapScript(encryptedSpec(), p)).CombinedOutput(); err != nil {
							t.Fatalf("%s: %v", out, err)
						}
					}
				}
				run()
				run()
				for _, name := range append([]string{encryptionBootstrapPending}, encryptionBootstrapObsoleteFiles...) {
					if _, err := os.Stat(filepath.Join(p.root, name)); !os.IsNotExist(err) {
						t.Fatalf("receipt cleanup retained %s: %v", name, err)
					}
				}
				if _, err := os.Stat(filepath.Join(p.root, encryptionBootstrapReceipt)); err != nil {
					t.Fatal("cleanup removed completion provenance", err)
				}
			})
		}
	}
}

func TestEncryptionBootstrapInputsPreserveActiveAttempt(t *testing.T) {
	p := dataPaths(t.TempDir())
	if err := os.MkdirAll(p.root, 0700); err != nil {
		t.Fatal(err)
	}
	names := append([]string{encryptionBootstrapPending, "bootstrap-encryption.sh", "encryption-bootstrap.sql", "postgresql.conf"}, encryptionBootstrapObsoleteFiles...)
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(p.root, name), []byte("active-attempt"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	unlock, err := lockEncryptionBootstrap(p)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	files := []renderedFile{{"bootstrap-encryption.sh", "replacement", true}, {"encryption-bootstrap.sql", "replacement", false}, {"postgresql.conf", "replacement", false}}
	// A busy wrapper must be detected before any Node file write is attempted.
	changed, err := writeRenderedPostgresFiles(nil, p, files, true)
	var retry *agent.RetryableApplyError
	if !errors.As(err, &retry) || len(changed) != 0 {
		t.Fatalf("active bootstrap was not retried: %v %v", changed, err)
	}
	for _, name := range names {
		content, err := os.ReadFile(filepath.Join(p.root, name))
		if err != nil || string(content) != "active-attempt" {
			t.Fatalf("active attempt changed: %s: %q %v", name, content, err)
		}
	}
}

func TestEncryptionBootstrapReceiptCleanupWaitsForWrapper(t *testing.T) {
	p := dataPaths(t.TempDir())
	if err := os.MkdirAll(p.root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := durableJSON(filepath.Join(p.root, encryptionBootstrapReceipt), true); err != nil {
		t.Fatal(err)
	}
	raw := filepath.Join(p.root, "encryption-bootstrap.log")
	if err := os.WriteFile(raw, []byte("private-bootstrap-output"), 0600); err != nil {
		t.Fatal(err)
	}
	unlock, err := lockEncryptionBootstrap(p)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if unlock != nil {
			unlock()
		}
	}()
	encryptionBootstrapFailure(p)
	var retry *agent.RetryableApplyError
	if err := initializeEncryption(t.Context(), encryptedSpec(), p); !errors.As(err, &retry) {
		t.Fatalf("apply did not retry locked cleanup: %v", err)
	}
	if _, err := os.Stat(raw); err != nil {
		t.Fatal("status cleaned output while wrapper held its lock", err)
	}
	unlock()
	unlock = nil
	encryptionBootstrapFailure(p)
	if _, err := os.Stat(raw); !os.IsNotExist(err) {
		t.Fatal("status did not replay cleanup after unlock", err)
	}
}
