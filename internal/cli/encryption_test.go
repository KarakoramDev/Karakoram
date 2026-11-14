// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestEncryptionCreateValidation(t *testing.T) {
	for _, tc := range []struct {
		flags []string
		want  string
	}{
		{[]string{"--encryption-mode", "automatic", "--kms", "transit"}, encryptionDataLoss},
		{[]string{"--encryption-mode", "automatic", "--acknowledge-data-loss"}, "--kms is required"},
		{[]string{"--encryption-mode", "bad"}, "automatic or manual"},
		{[]string{"--kms", "transit"}, "--encryption-mode is required"},
		{[]string{"--encryption-mode", "manual", "--kms", "transit", "--acknowledge-data-loss"}, "--kms-credential-file is required"},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("invalid create submitted") }))
		args := append([]string{"clusters", "create", "database"}, tc.flags...)
		code, _, stderr := runCLI(t, server.URL, "yes\n", false, args...)
		server.Close()
		if code == 0 || !strings.Contains(stderr, tc.want) {
			t.Fatalf("%v: code=%d stderr=%s", tc.flags, code, stderr)
		}
	}
}

func TestEncryptionCredentialFlags(t *testing.T) {
	root := NewCommand(Options{})
	for _, path := range [][]string{{"kms-providers", "create"}, {"kms-providers", "update"}, {"kms-providers", "verify"}, {"clusters", "unlock"}, {"clusters", "encryption", "rotate"}} {
		cmd, _, err := root.Find(path)
		if err != nil {
			t.Fatal(err)
		}
		if cmd.Flags().Lookup("credential") != nil {
			t.Fatalf("%v accepts plaintext credential flag", path)
		}
		if cmd.Flags().Lookup("credential-file") == nil {
			t.Fatalf("%v lacks secure input", path)
		}
	}
}

func TestEncryptionRequests(t *testing.T) {
	for _, action := range []string{"unlock", "rotate", "create"} {
		t.Run(action, func(t *testing.T) {
			submitted := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(`{"spec":{"encryption":{"mode":"manual"}}}`))
					return
				}
				submitted = true
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				credential := body["credential"]
				if action == "create" {
					credential = nested(body, "spec", "encryption", "credential")
					if nested(body, "spec", "encryption", "acknowledgeDataLoss") != true {
						t.Error("ack missing")
					}
				}
				if credential != "synthetic-input" {
					t.Error("credential not sent")
				}
				if action == "unlock" && body["ttlSeconds"] != float64(120) {
					t.Errorf("ttl=%v", body["ttlSeconds"])
				}
				_, _ = w.Write([]byte(`{"members":["member-1"],"expiresAt":"2026-01-01T00:00:00Z","operationId":"rotation-1"}`))
			}))
			defer server.Close()
			args := []string{"clusters", "unlock", "database", "--ttl", "2m", "--credential-file", "-"}
			if action == "rotate" {
				args = []string{"clusters", "encryption", "rotate", "database", "--credential-file", "-"}
			}
			if action == "create" {
				args = []string{"clusters", "create", "database", "--encryption-mode", "manual", "--kms", "transit", "--acknowledge-data-loss", "--kms-credential-file", "-"}
			}
			code, out, stderr := runCLI(t, server.URL, "synthetic-input\n", false, args...)
			if code != 0 || !submitted {
				t.Fatalf("code=%d out=%s err=%s", code, out, stderr)
			}
			if strings.Contains(out+stderr, "synthetic-input") {
				t.Fatal("credential leaked")
			}
		})
	}
}

func TestEncryptionOutputWarning(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"database","spec":{"encryption":{"mode":"automatic","kms":"transit"}},"status":{"phase":"Ready","encryption":{"mode":"automatic","kms":"transit","state":"Locked","lockedMembers":["member-1"],"keys":[{"id":"key-1","kmsKey":{"name":"database-key","version":2},"kcv":"1234","active":true,"imported":false}],"lastRotation":{"phase":"Succeeded"}},"conditions":[{"type":"EncryptionKeyReachableFromPlatform","status":"True","message":"credential reachable from platform"}]}}`))
	}))
	defer server.Close()
	for _, format := range []string{"table", "json", "yaml"} {
		code, out, stderr := runCLI(t, server.URL, "", false, "clusters", "get", "database", "-o", format)
		if code != 0 || !strings.Contains(stderr, encryptionDataLoss) || !strings.Contains(stderr, "database-key") || !strings.Contains(stderr, "1234") || !strings.Contains(stderr, "credential reachable from platform") || !strings.Contains(out, "encryption") {
			t.Fatalf("%s: code=%d out=%s err=%s", format, code, out, stderr)
		}
	}
}

func TestEncryptedRestoreIntoNew(t *testing.T) {
	for _, tc := range []struct {
		name, mode, input, wantMode, wantKMS, wantError string
		flags                                           []string
	}{
		{name: "fresh acknowledgement required", mode: "automatic", wantError: "--acknowledge-data-loss"},
		{name: "automatic defaults", mode: "automatic", wantMode: "automatic", wantKMS: "transit", flags: []string{"--acknowledge-data-loss"}},
		{name: "manual defaults", mode: "manual", input: "synthetic-input\n", wantMode: "manual", wantKMS: "transit", flags: []string{"--acknowledge-data-loss", "--kms-credential-file", "-"}},
		{name: "manual requires secure input", mode: "manual", wantError: "--kms-credential-file is required", flags: []string{"--acknowledge-data-loss"}},
		{name: "mode override", mode: "manual", wantMode: "automatic", wantKMS: "transit", flags: []string{"--acknowledge-data-loss", "--encryption-mode", "automatic"}},
		{name: "kms override", mode: "automatic", wantMode: "automatic", wantKMS: "other", flags: []string{"--acknowledge-data-loss", "--kms", "other"}},
		{name: "manual override", mode: "automatic", input: "synthetic-input", wantMode: "manual", wantKMS: "transit", flags: []string{"--acknowledge-data-loss", "--encryption-mode", "manual", "--kms-credential-file", "-"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			posts := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodGet {
					_ = json.NewEncoder(w).Encode(map[string]any{"spec": map[string]any{"provider": "postgres", "encryption": map[string]any{"mode": tc.mode, "kms": "transit", "acknowledgeDataLoss": true, "uid": "old-id", "acknowledgedBy": "old-actor", "acknowledgedAt": "old-time"}}})
					return
				}
				posts++
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
					return
				}
				enc, _ := nested(body, "spec", "encryption").(map[string]any)
				if enc["mode"] != tc.wantMode || enc["kms"] != tc.wantKMS || enc["acknowledgeDataLoss"] != true {
					t.Errorf("wrong encryption inputs: %v", enc)
				}
				for key := range enc {
					if key != "mode" && key != "kms" && key != "acknowledgeDataLoss" && key != "credential" {
						t.Errorf("copied output-only field %s", key)
					}
				}
				if tc.wantMode == "manual" && enc["credential"] != "synthetic-input" {
					t.Error("manual credential missing")
				}
				if nested(body, "spec", "dataSource", "backup") != "base" {
					t.Error("lost restore source")
				}
				_, _ = io.WriteString(w, `{"name":"copy","spec":{"encryption":{"mode":"automatic"}},"status":{"encryption":{"state":"Locked"},"conditions":[{"type":"EncryptionKeyReachableFromPlatform","status":"True","message":"same-platform risk"}]}}`)
			}))
			defer server.Close()
			args := append([]string{"restores", "create", "source", "--backup", "base", "--into-new", "copy"}, tc.flags...)
			code, out, stderr := runCLI(t, server.URL, tc.input, false, args...)
			if tc.wantError != "" {
				if code != 2 || posts != 0 || !strings.Contains(stderr, tc.wantError) {
					t.Fatalf("code=%d posts=%d err=%s", code, posts, stderr)
				}
			} else if code != 0 || posts != 1 || !strings.Contains(stderr, encryptionDataLoss) || !strings.Contains(stderr, "same-platform risk") {
				t.Fatalf("code=%d posts=%d out=%s err=%s", code, posts, out, stderr)
			}
			if strings.Contains(out+stderr, "synthetic-input") {
				t.Fatal("credential leaked")
			}
		})
	}
}

type unreadEncryptionInput struct{ t *testing.T }

func (r unreadEncryptionInput) Read([]byte) (int, error) {
	r.t.Error("conflicting stdin flags consumed input")
	return 0, io.EOF
}

func TestEncryptionRejectsSharedStdinBeforeReading(t *testing.T) {
	for _, args := range [][]string{
		{"clusters", "create", "-f", "-", "--kms-credential-file", "-"},
		{"restores", "create", "source", "--into-new", "copy", "-f", "-", "--kms-credential-file", "-"},
	} {
		var stderr bytes.Buffer
		code := Run(context.Background(), Options{ConfigPath: filepath.Join(t.TempDir(), "config.yaml"), In: unreadEncryptionInput{t}, Out: io.Discard, Err: &stderr}, append([]string{"--server", "http://localhost:1"}, args...))
		if code != 2 || !strings.Contains(stderr.String(), "cannot both read stdin") {
			t.Fatalf("code=%d err=%s", code, &stderr)
		}
	}
}

func TestEncryptionUnlockTTLBounds(t *testing.T) {
	for _, ttl := range []string{"1", "59", "59s", "60", "1m", "3600", "1h", "3601"} {
		t.Run(ttl, func(t *testing.T) {
			valid := ttl == "60" || ttl == "1m" || ttl == "3600" || ttl == "1h"
			posts := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts++
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"members":[],"expiresAt":"2026-01-01T00:00:00Z"}`)
			}))
			defer server.Close()
			code, _, stderr := runCLI(t, server.URL, "synthetic-input", false, "clusters", "unlock", "database", "--ttl", ttl, "--credential-file", "-")
			if valid {
				if code != 0 || posts != 1 {
					t.Fatalf("code=%d posts=%d err=%s", code, posts, stderr)
				}
			} else if code != 2 || posts != 0 || !strings.Contains(stderr, "between 60 and 3600") {
				t.Fatalf("code=%d posts=%d err=%s", code, posts, stderr)
			}
		})
	}
}
