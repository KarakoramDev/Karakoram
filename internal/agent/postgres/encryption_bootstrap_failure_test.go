// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestEncryptionBootstrapFailureEvidence(t *testing.T) {
	for _, tc := range []struct {
		name, state, function string
		terminal              bool
	}{
		{"missing API", "42883", "ParseFuncOrColumn", true},
		{"broker unreachable", "XX000", "pg_tde_create_key", false},
		{"remote spoof", "XX000", "ParseFuncOrColumn", false},
		{"wrong native origin", "42883", "pg_tde_create_key", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := dataPaths(t.TempDir())
			if err := os.MkdirAll(p.root, 0700); err != nil {
				t.Fatal(err)
			}
			write := func(name, body string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(p.root, name), []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			write(encryptionBootstrapPending, "true\n")
			write("encryption-bootstrap.stage", "principal-key-setup\n")
			write("encryption-bootstrap.stderr", "psql: ERROR: 42883: function pg_tde_missing() does not exist\npassword=private\nhttps://user:private@host/path?key=private\n")
			write("encryption-bootstrap-native.json", `{"state_code":"`+tc.state+`","error_severity":"ERROR","func_name":"`+tc.function+`","message":"function pg_tde_missing() does not exist"}`+"\n")
			if message, terminal := encryptionBootstrapFailure(p); !strings.Contains(message, "pending at principal-key-setup") || terminal {
				t.Fatal("running attempt was terminal or hid its latest diagnostic")
			}
			write("encryption-bootstrap.exit", "3\n")
			write("encryption-bootstrap.log", strings.Repeat("postmaster diagnostic\n", 1000))
			message, terminal := encryptionBootstrapFailure(p)
			if terminal != tc.terminal || !strings.Contains(message, "principal-key-setup") || !strings.Contains(message, "SQLSTATE "+tc.state) || strings.Contains(message, "pg_tde_missing") || strings.Contains(message, "private@") || strings.Contains(message, "password=private") || len(message) > encryptionDiagnosticLimit {
				t.Fatalf("message=%q terminal=%v", message, terminal)
			}
			write(encryptionBootstrapReceipt, "true\n")
			if message, terminal = encryptionBootstrapFailure(p); message != "" || terminal {
				t.Fatal("success retained failure")
			}
		})
	}
}

func TestEncryptionBootstrapDiagnosticFilesRejectSymlinks(t *testing.T) {
	p := dataPaths(t.TempDir())
	if err := os.MkdirAll(p.root, 0700); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "output")
	if err := os.WriteFile(target, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(p.root, "encryption-bootstrap.stderr")); err != nil {
		t.Fatal(err)
	}
	if got := encryptionBootstrapTail(p, "encryption-bootstrap.stderr", 4096); got != "" {
		t.Fatal("followed diagnostic symlink")
	}
}

func TestEncryptionBootstrapDiagnosticAllowlist(t *testing.T) {
	for _, text := range []string{
		"Authorization: Bearer " + strings.Repeat("a1", 32),
		"X-Vault-Token: confidential-vault-credential",
		`{"key":"confidential-engine-key"}`,
		"password=\n" + strings.Repeat("confidential-password\n", 2000),
		"unlabeled " + strings.Repeat("abcDEF01", 8),
		"unlabeled " + strings.Repeat("abc_DEF-", 8),
		"https://user:confidential@host/path?key=confidential",
	} {
		p := dataPaths(t.TempDir())
		if err := os.MkdirAll(p.root, 0700); err != nil {
			t.Fatal(err)
		}
		native, err := json.Marshal(map[string]string{"state_code": "XX000", "error_severity": "ERROR", "message": text, "func_name": "pg_tde_create_key"})
		if err != nil {
			t.Fatal(err)
		}
		for name, body := range map[string]string{
			encryptionBootstrapPending:         "true\n",
			"encryption-bootstrap.stage":       "principal-key-setup\n",
			"encryption-bootstrap.exit":        "3\n",
			"encryption-bootstrap.stderr":      text,
			"encryption-bootstrap.log":         text,
			"encryption-bootstrap-native.json": string(native) + "\n",
		} {
			if err := os.WriteFile(filepath.Join(p.root, name), []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
		}
		message, terminal := encryptionBootstrapFailure(p)
		want := "encrypted PostgreSQL bootstrap failed at principal-key-setup; category=native-bootstrap-error; origin=local-bootstrap"
		// An oversized JSON record can be omitted, but never copied as text.
		if message != want && message != want+"; SQLSTATE XX000; severity=ERROR" || terminal {
			t.Fatalf("non-allowlisted diagnostic: %q terminal=%v", message, terminal)
		}
		for _, name := range []string{"encryption-bootstrap.stderr", "encryption-bootstrap.log", "encryption-bootstrap-native.json"} {
			if _, err := os.Stat(filepath.Join(p.root, name)); !os.IsNotExist(err) {
				t.Fatalf("raw output retained: %s: %v", name, err)
			}
		}
		record, err := os.ReadFile(filepath.Join(p.root, encryptionBootstrapDiagnosticFile))
		if err != nil || strings.Contains(string(record), "confidential") || strings.Contains(string(record), "message") {
			t.Fatalf("unsafe persisted record: %s: %v", record, err)
		}
		if again, _ := encryptionBootstrapFailure(p); again != message {
			t.Fatalf("diagnostic lost after classification: %q", again)
		}
	}
}

func TestEncryptionBootstrapPhysicalRecoveryInvalidatesFailure(t *testing.T) {
	for _, method := range []string{"seed", "restore"} {
		for _, success := range []bool{false, true} {
			t.Run(method+"/"+map[bool]string{false: "failed", true: "successful"}[success], func(t *testing.T) {
				p := dataPaths(t.TempDir())
				if err := os.MkdirAll(p.root, 0700); err != nil {
					t.Fatal(err)
				}
				for name, body := range map[string]string{
					encryptionBootstrapPending:           "true\n",
					"encryption-bootstrap.stage":         "principal-key-setup\n",
					"encryption-bootstrap.exit":          "3\n",
					"encryption-bootstrap-native.json":   `{"state_code":"42883","error_severity":"ERROR","func_name":"ParseFuncOrColumn","message":"function pg_tde_missing() does not exist"}` + "\n",
					"encryption-bootstrap-terminal.json": "true\n",
				} {
					if err := os.WriteFile(filepath.Join(p.root, name), []byte(body), 0600); err != nil {
						t.Fatal(err)
					}
				}
				if _, terminal := encryptionBootstrapFailure(p); !terminal {
					t.Fatal("missing initial local failure")
				}
				if method == "seed" {
					if err := beginEncryptionPhysicalSeed(encryptedSpec(), p); err != nil {
						t.Fatal(err)
					}
				} else if out, err := exec.Command("/bin/sh", "-c", encryptionClearPendingScript(p)).CombinedOutput(); err != nil {
					t.Fatalf("%s: %v", out, err)
				}
				if success {
					if err := recordEncryptionBootstrap(encryptedSpec(), p); err != nil {
						t.Fatal(err)
					}
				}
				if message, terminal := encryptionBootstrapFailure(p); message != "" || terminal {
					t.Fatalf("physical recovery retained local failure: %q %v", message, terminal)
				}
				for _, name := range encryptionBootstrapObsoleteFiles {
					if _, err := os.Stat(filepath.Join(p.root, name)); !os.IsNotExist(err) {
						t.Fatalf("obsolete diagnostic %s: %v", name, err)
					}
				}
			})
		}
	}
}
