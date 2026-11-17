// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package vault

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/kms"
)

// TestTransitIntegration uses disposable, loopback-only dev servers, never an existing KMS.
func TestTransitIntegration(t *testing.T) {
	for _, env := range []string{"KARAKORAM_TEST_VAULT_BIN", "KARAKORAM_TEST_OPENBAO_BIN"} {
		t.Run(env, func(t *testing.T) {
			bin := os.Getenv(env)
			if bin == "" {
				t.Skip("native test binary not configured")
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			addr := ln.Addr().String()
			ln.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, bin, "server", "-dev", "-dev-no-store-token", "-dev-listen-address="+addr, "-dev-root-token-id=integration-root")
			// Dev server output contains the root credential; do not retain or print it.
			// -dev-no-store-token and a private HOME keep it from writing a token helper file.
			cmd.Env = append(os.Environ(), "HOME="+t.TempDir())
			if err := cmd.Start(); err != nil {
				t.Fatal("start dev server failed")
			}
			t.Cleanup(func() { cancel(); _ = cmd.Wait() })
			public, _ := json.Marshal(config{Address: "http://" + addr, TransitMount: "transit", KeyName: "cluster", Auth: "token"})
			admin, err := newStore(public)
			if err != nil {
				t.Fatal(err)
			}
			defer admin.Close()
			ready := false
			for range 200 {
				r, e := admin.client.Get("http://" + addr + "/v1/sys/health")
				if e == nil {
					r.Body.Close()
					if r.StatusCode == http.StatusOK {
						ready = true
						break
					}
				}
				select {
				case <-ctx.Done():
					t.Fatal("dev server startup timed out")
				case <-time.After(50 * time.Millisecond):
				}
			}
			if !ready {
				t.Fatal("dev server did not become ready")
			}
			setup := func(path string, body any) response {
				r, _, e := admin.request(ctx, "POST", path, "integration-root", body, 0, false)
				if e != nil {
					t.Fatalf("setup %s: %v", path, e)
				}
				return r
			}
			setup("sys/mounts/transit", map[string]string{"type": "transit"})
			setup("transit/keys/cluster", map[string]string{"type": "aes256-gcm96"})
			policy := `path "transit/encrypt/cluster" { capabilities = ["update"] }
path "transit/decrypt/cluster" { capabilities = ["update"] }
path "transit/rewrap/cluster" { capabilities = ["update"] }
path "transit/keys/cluster" { capabilities = ["read"] }`
			setup("sys/policies/acl/cluster", map[string]string{"policy": policy})
			narrow := setup("auth/token/create", map[string]any{"policies": []string{"cluster"}, "no_default_policy": true}).Auth.ClientToken
			defer clear(narrow)
			if len(narrow) == 0 {
				t.Fatal("missing narrow-policy credential")
			}
			// Keep native-AAD compatibility evidence separate from the plugin envelope.
			probe, _, err := admin.request(ctx, "POST", "transit/encrypt/cluster", string(narrow), map[string][]byte{"plaintext": []byte("native-probe"), "associated_data": []byte("native-binding")}, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			probeBody := map[string]any{"ciphertext": probe.Data.Ciphertext, "associated_data": []byte("wrong-binding")}
			if _, _, err = admin.request(ctx, "POST", "transit/decrypt/cluster", string(narrow), probeBody, 0, false); !errors.Is(err, kms.ErrKeyMismatch) {
				t.Fatalf("native associated_data not enforced: %v", err)
			}
			probeBody["associated_data"] = []byte("native-binding")
			decoded, _, err := admin.request(ctx, "POST", "transit/decrypt/cluster", string(narrow), probeBody, 0, false)
			if err != nil || string(decoded.Data.Plaintext) != "native-probe" {
				t.Fatalf("native AAD round trip: %v", err)
			}
			clear(decoded.Data.Plaintext)
			t.Log("native associated_data is enforced; using envelope binding for rewrap compatibility")
			setup("sys/auth/approle", map[string]string{"type": "approle"})
			setup("auth/approle/role/cluster", map[string]any{"token_policies": []string{"cluster"}, "token_no_default_policy": true, "secret_id_num_uses": 0})
			// Read role-id and secret-id with a small typed response: neither enters diagnostics.
			readField := func(method, path, field string) string {
				req, _ := http.NewRequestWithContext(ctx, method, "http://"+addr+"/v1/"+path, nil)
				req.Header.Set("X-Vault-Token", "integration-root")
				r, e := admin.client.Do(req)
				if e != nil {
					t.Fatal("setup request failed")
				}
				defer r.Body.Close()
				var out struct {
					Data map[string]json.RawMessage `json:"data"`
				}
				if r.StatusCode != 200 || json.NewDecoder(r.Body).Decode(&out) != nil {
					t.Fatal("invalid setup response")
				}
				var value string
				if json.Unmarshal(out.Data[field], &value) != nil || value == "" {
					t.Fatal("missing setup field")
				}
				return value
			}
			role := readField("GET", "auth/approle/role/cluster/role-id", "role_id")
			credential := readField("POST", "auth/approle/role/cluster/secret-id", "secret_id")
			for _, auth := range []string{"token", "approle"} {
				t.Run(auth, func(t *testing.T) {
					c := config{Address: "http://" + addr, TransitMount: "transit", KeyName: "cluster", Auth: auth}
					cred := narrow
					if auth == "approle" {
						c.RoleID = role
						cred = []byte(credential)
					}
					pub, _ := json.Marshal(c)
					store, e := open(ctx, pub, []byte(cred))
					if e != nil {
						t.Fatal(e)
					}
					defer store.Close()
					id, e := store.Identity(ctx)
					if e != nil || id.Name != "transit/cluster" || !id.Rotatable {
						t.Fatalf("identity failed: %v", e)
					}
					plain, aad := []byte("synthetic-cluster-root-material"), []byte("cluster-binding")
					wrapped, e := store.Wrap(ctx, plain, aad)
					if e != nil {
						t.Fatal(e)
					}
					if _, e = store.Unwrap(ctx, wrapped, []byte("wrong-binding")); !errors.Is(e, kms.ErrKeyMismatch) {
						t.Fatalf("envelope binding not enforced: %v", e)
					}
					got, e := store.Unwrap(ctx, wrapped, aad)
					if e != nil || string(got) != string(plain) {
						t.Fatalf("unwrap failed: %v", e)
					}
					setup("transit/keys/cluster/rotate", map[string]any{})
					rewrapped, e := store.Rewrap(ctx, wrapped, aad)
					if e != nil || string(rewrapped) == string(wrapped) {
						t.Fatalf("rewrap failed: %v", e)
					}
					latest, e := store.Identity(ctx)
					if e != nil || latest.Version != id.Version+1 || !strings.HasPrefix(string(rewrapped), fmt.Sprintf("vault:v%d:", latest.Version)) {
						t.Fatalf("rotation identity failed: %v", e)
					}
					got, e = store.Unwrap(ctx, rewrapped, aad)
					if e != nil || string(got) != string(plain) {
						t.Fatalf("rotated unwrap failed: %v", e)
					}
					delegation, e := store.Delegate(ctx, rewrapped, aad, time.Minute)
					if e != nil || !delegation.ExpiresAt.After(time.Now()) {
						t.Fatalf("delegate failed: %v", e)
					}
					got, e = redeem(ctx, pub, delegation.Handle, aad)
					if e != nil || string(got) != string(plain) {
						t.Fatalf("redeem failed: %v", e)
					}
					if _, e = redeem(ctx, pub, delegation.Handle, aad); !errors.Is(e, kms.ErrDelegationSpent) {
						t.Fatalf("second redeem: %v", e)
					}
					wrong, e := store.Delegate(ctx, rewrapped, aad, time.Minute)
					if e != nil {
						t.Fatal(e)
					}
					if _, e = redeem(ctx, pub, wrong.Handle, []byte("wrong-binding")); !errors.Is(e, kms.ErrKeyMismatch) {
						t.Fatalf("redeem binding not enforced: %v", e)
					}
					t.Log("AEAD binding, identity, escrow, rotation and single-use delegation passed")
				})
			}
			store, err := open(ctx, public, narrow)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			plain, aad := []byte("restored-key-retry"), []byte("restored-key-binding")
			wrapped, err := store.Wrap(ctx, plain, aad)
			if err != nil {
				t.Fatal(err)
			}
			setup("transit/keys/cluster/config", map[string]bool{"deletion_allowed": true, "allow_plaintext_backup": true, "exportable": true})
			backupRequest, err := http.NewRequestWithContext(ctx, "GET", "http://"+addr+"/v1/transit/backup/cluster", nil)
			if err != nil {
				t.Fatal("build key backup request failed")
			}
			backupRequest.Header.Set("X-Vault-Token", "integration-root")
			backupResponse, err := admin.client.Do(backupRequest)
			if err != nil {
				t.Fatal("key backup request failed")
			}
			var backup struct {
				Data struct {
					Backup string `json:"backup"`
				} `json:"data"`
			}
			err = json.NewDecoder(backupResponse.Body).Decode(&backup)
			backupResponse.Body.Close()
			if err != nil || backupResponse.StatusCode != http.StatusOK || backup.Data.Backup == "" {
				t.Fatalf("key backup failed: HTTP %d, invalid response: %t", backupResponse.StatusCode, err != nil)
			}
			if _, _, err := admin.request(ctx, "DELETE", "transit/keys/cluster", "integration-root", nil, 0, false); err != nil {
				t.Fatal(err)
			}
			for _, probe := range []struct {
				method, path string
				body         any
				status       int
			}{
				{"GET", "transit/keys/cluster", nil, http.StatusNotFound},
				{"POST", "transit/decrypt/cluster", map[string]string{"ciphertext": "vault:v1:AAAA"}, http.StatusBadRequest},
				{"POST", "transit/rewrap/cluster", map[string]string{"ciphertext": "vault:v1:AAAA"}, http.StatusBadRequest},
			} {
				_, status, err := admin.request(ctx, probe.method, probe.path, string(narrow), probe.body, 0, false)
				if status != probe.status || !errors.Is(err, kms.ErrKeyNotFound) {
					t.Fatalf("deleted Transit key %s: HTTP %d, %v", probe.path, status, err)
				}
				t.Logf("deleted Transit key %s: HTTP %d, classified key not found", probe.path, status)
			}
			if _, err := store.Unwrap(ctx, wrapped, aad); !errors.Is(err, kms.ErrKeyNotFound) {
				t.Fatalf("deleted original key decryption: %v", err)
			}
			// An absent mount is not proof that the configured key was deleted.
			missingMount, err := newStore(public)
			if err != nil {
				t.Fatal(err)
			}
			defer missingMount.Close()
			missingMount.cfg.TransitMount = "disabled"
			_, status, err := missingMount.request(ctx, "GET", missingMount.path("keys"), "integration-root", nil, 0, false)
			if status != http.StatusNotFound || !errors.Is(err, kms.ErrInvalidConfig) {
				t.Fatalf("absent Transit mount: HTTP %d, %v", status, err)
			}
			setup("transit/restore/cluster", map[string]string{"backup": backup.Data.Backup})
			backup.Data.Backup = ""
			if _, err := store.Identity(ctx); err != nil {
				t.Fatalf("restored key identity retry: %v", err)
			}
			recovered, err := store.Unwrap(ctx, wrapped, aad)
			if err != nil || string(recovered) != string(plain) {
				t.Fatalf("restored original key decryption retry: %v", err)
			}
			clear(recovered)
			t.Log("restored original Transit key: identity and decryption retry passed")
		})
	}
}
