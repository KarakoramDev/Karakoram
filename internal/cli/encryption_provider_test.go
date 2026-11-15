// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestKMSProviderCreateAndVerify(t *testing.T) {
	for _, action := range []string{"create", "verify"} {
		t.Run(action, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("namespace") != "production" {
					t.Error("missing namespace")
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				if body["credential"] != "synthetic-input" {
					t.Error("missing credential")
				}
				if action == "create" && (body["name"] != "transit" || body["type"] != "vault" || nested(body, "config", "keyName") != "database-key") {
					t.Errorf("wrong public body")
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"verified":true,"key":{"name":"database-key","version":3}}`))
			}))
			defer server.Close()
			args := []string{"kms-providers", action, "transit", "-n", "production", "--credential-file", "-"}
			if action == "create" {
				args = append(args, "--type", "vault", "--address", "https://kms.example.com", "--transit-mount", "transit", "--key-name", "database-key")
			}
			code, out, stderr := runCLI(t, server.URL, "synthetic-input", false, args...)
			if code != 0 || !strings.Contains(out, "database-key") || strings.Contains(out+stderr, "synthetic-input") {
				t.Fatalf("code=%d out=%s err=%s", code, out, stderr)
			}
		})
	}
}

func TestKMSDeleteReferencedAndCredentialErrorRedaction(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"Conflict","message":"KMS provider is referenced by clusters"}`))
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":"InvalidCredential","message":"rejected synthetic-input"}`))
	}))
	defer server.Close()
	code, _, stderr := runCLI(t, server.URL, "", false, "kms-providers", "delete", "transit", "--yes")
	if code == 0 || !strings.Contains(stderr, "409") || !strings.Contains(stderr, "referenced by clusters") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	code, out, stderr := runCLI(t, server.URL, "synthetic-input", false, "kms-providers", "verify", "transit", "--credential-file", "-")
	if code == 0 || strings.Contains(out+stderr, "synthetic-input") || !strings.Contains(stderr, "[redacted]") {
		t.Fatalf("code=%d out=%s stderr=%s", code, out, stderr)
	}
}

func TestKMSFailedDependencyDiagnostics(t *testing.T) {
	for _, category := range []string{"kms_denied", "kms_unreachable", "kms_error"} {
		t.Run(category, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusFailedDependency)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": category, "message": "KMS dependency failed"})
			}))
			defer server.Close()
			code, out, stderr := runCLI(t, server.URL, "synthetic-input", false, "kms-providers", "verify", "transit", "--credential-file", "-")
			if code != 1 || !strings.Contains(stderr, "424") || !strings.Contains(stderr, category) || !strings.Contains(stderr, "KMS dependency failed") || strings.Contains(out+stderr, "synthetic-input") {
				t.Fatalf("code=%d out=%s stderr=%s", code, out, stderr)
			}
		})
	}
}

func TestAutomaticRotationOmitsCredential(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"spec":{"encryption":{"mode":"automatic"}}}`))
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if _, ok := body["credential"]; ok {
			t.Error("automatic rotation sent credential")
		}
		_, _ = w.Write([]byte(`{"operationId":"rotation-1"}`))
	}))
	defer server.Close()
	code, out, stderr := runCLI(t, server.URL, "", false, "clusters", "encryption", "rotate", "database")
	if code != 0 || !strings.Contains(out, "rotation-1") {
		t.Fatalf("code=%d out=%s err=%s", code, out, stderr)
	}
}
