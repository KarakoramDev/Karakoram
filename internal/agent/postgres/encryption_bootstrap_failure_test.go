// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"os"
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
			write("encryption-bootstrap.stage", "principal-key-setup\n")
			write("encryption-bootstrap.stderr", "psql: ERROR: 42883: function pg_tde_missing() does not exist\npassword=private\nhttps://user:private@host/path?key=private\n")
			write("encryption-bootstrap-native.json", `{"state_code":"`+tc.state+`","error_severity":"ERROR","func_name":"`+tc.function+`","message":"function pg_tde_missing() does not exist"}`+"\n")
			if message, terminal := encryptionBootstrapFailure(p); !strings.Contains(message, "pending at principal-key-setup") || terminal {
				t.Fatal("running attempt was terminal or hid its latest diagnostic")
			}
			write("encryption-bootstrap.exit", "3\n")
			write("encryption-bootstrap.log", strings.Repeat("postmaster diagnostic\n", 1000))
			message, terminal := encryptionBootstrapFailure(p)
			if terminal != tc.terminal || !strings.Contains(message, "principal-key-setup") || !strings.Contains(message, "pg_tde_missing") || strings.Contains(message, "private@") || strings.Contains(message, "password=private") || len(message) > 4096 {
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

func TestEncryptionBootstrapDiagnosticRedactsCredentials(t *testing.T) {
	for _, text := range []string{
		`failed https://user:credential@host/path?signature=credential`,
		`failed https://user:cred'ential@host/path`,
		`token=credential password=credential secretKey=credential`,
		`{"token":"credential","secretAccessKey":"credential"}`,
	} {
		got := encryptionBootstrapDiagnostic(text)
		if strings.Contains(got, "credential") || strings.Contains(got, "cred'ential") || strings.Contains(got, "https://") {
			t.Fatalf("unsafe bootstrap diagnostic: %q", got)
		}
	}
}
