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
			cmd := exec.CommandContext(ctx, bin, "server", "-dev", "-dev-listen-address="+addr, "-dev-root-token-id=integration-root")
			// Dev server output contains the root credential; do not retain or print it.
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
		})
	}
}
