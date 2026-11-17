// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package vault

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/kms"
)

func publicConfig(address, auth string) json.RawMessage {
	c := config{Address: address, KeyName: "cluster", Auth: auth}
	if auth == "approle" {
		c.RoleID = "public-role"
	}
	b, _ := json.Marshal(c)
	return b
}

func TestNormalize(t *testing.T) {
	p, ok := kms.Lookup("vault")
	if !ok {
		t.Fatal("not registered")
	}
	good := []string{
		`{"address":"https://kms.example/","keyName":"cluster","auth":"token"}`,
		`{"address":"http://localhost:8200","keyName":"cluster","auth":"approle","roleId":"public-role"}`,
	}
	for _, in := range good {
		out, err := p.Normalize([]byte(in))
		if err != nil {
			t.Fatal(err)
		}
		var c config
		_ = json.Unmarshal(out, &c)
		if c.TransitMount != "transit" || strings.HasSuffix(c.Address, "/") || (c.Auth == "approle" && c.AppRoleMount != "approle") {
			t.Fatal("defaults not normalized")
		}
		again, err := p.Normalize(out)
		if err != nil || string(again) != string(out) {
			t.Fatal("normalization is not idempotent")
		}
	}
	for _, extra := range []string{
		`"address":"http://kms.example"`, `"address":"http://127.0.0.2"`, `"address":"https://user:pass@kms.example"`,
		`"address":"https://kms.example/path"`, `"address":"https://kms.example?x=y"`, `"address":"ftp://kms.example"`,
		`"keyName":"../cluster"`, `"transitMount":"transit/../other"`, `"keyName":""`, `"auth":"other"`,
		`"caPEM":"not-a-certificate"`, `"delegationTTL":"1m"`, `"credential":"must-not-be-public"`, `"roleId":"unexpected"`,
		`"namespace":"bad\r\nheader"`,
	} {
		var m map[string]any
		_ = json.Unmarshal(publicConfig("https://kms.example", "token"), &m)
		var patch map[string]any
		_ = json.Unmarshal([]byte("{"+extra+"}"), &patch)
		for k, v := range patch {
			m[k] = v
		}
		in, _ := json.Marshal(m)
		if _, err := p.Normalize(in); !errors.Is(err, kms.ErrInvalidConfig) {
			t.Fatalf("accepted invalid configuration field: %s", strings.Split(extra, ":")[0])
		}
	}
	for _, in := range []string{"null", "{}", "[]", string(publicConfig("https://kms.example", "token")) + " {}"} {
		if _, err := p.Normalize([]byte(in)); !errors.Is(err, kms.ErrInvalidConfig) {
			t.Fatal("accepted invalid JSON configuration")
		}
	}
	for _, b := range [][]byte{nil, []byte("has space"), []byte("line\nfeed"), {0xff}, []byte(strings.Repeat("x", 16385))} {
		if !errors.Is(p.ValidateCredential(b), kms.ErrInvalidConfig) {
			t.Fatal("accepted malformed credential")
		}
	}
	if err := p.ValidateCredential([]byte("synthetic-id")); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPPaths(t *testing.T) {
	ctx := context.Background()
	seen := map[string]int{}
	created := time.Now().UTC().Truncate(time.Second)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen[r.URL.Path]++
		if r.Header.Get("X-Vault-Namespace") != "team" {
			t.Error("namespace missing")
		}
		if strings.HasPrefix(r.URL.Path, "/v1/sys/wrapping/") {
			if r.Header.Get("X-Vault-Token") != "one-shot" {
				t.Error("redeem used provider credential")
			}
		} else if r.Header.Get("X-Vault-Token") != "provider-credential" {
			t.Error("credential missing")
		}
		if r.URL.Path == "/v1/transit/keys/cluster" {
			if r.Method != "GET" {
				t.Error("identity method")
			}
			fmt.Fprint(w, `{"data":{"type":"aes256-gcm96","latest_version":2,"min_decryption_version":1}}`)
			return
		}
		if r.Method != "POST" {
			t.Error("wrong method")
		}
		if r.URL.Path == "/v1/sys/wrapping/lookup" {
			fmt.Fprint(w, `{"data":{"creation_path":"transit/decrypt/cluster"}}`)
			return
		}
		if r.URL.Path == "/v1/sys/wrapping/unwrap" {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string][]byte{"plaintext": envelope([]byte("plain"), []byte("binding"))}})
			return
		}
		var body map[string]string
		if json.NewDecoder(r.Body).Decode(&body) != nil {
			t.Error("invalid body")
		}
		if _, ok := body["associated_data"]; ok {
			t.Error("native associated data breaks Transit rewrap")
		}
		if r.URL.Path == "/v1/transit/encrypt/cluster" {
			if body["plaintext"] != base64.StdEncoding.EncodeToString(envelope([]byte("plain"), []byte("binding"))) {
				t.Error("plaintext encoding")
			}
			fmt.Fprint(w, `{"data":{"ciphertext":"vault:v2:opaque"}}`)
			return
		}
		if body["ciphertext"] != "vault:v2:opaque" {
			t.Error("ciphertext changed")
		}
		if r.Header.Get("X-Vault-Wrap-TTL") != "" {
			if r.Header.Get("X-Vault-Wrap-TTL") != "1m0s" {
				t.Error("ttl changed")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"wrap_info": map[string]any{"token": "one-shot", "ttl": 60, "creation_time": created, "creation_path": "transit/decrypt/cluster"}})
			return
		}
		if r.URL.Path == "/v1/transit/rewrap/cluster" {
			fmt.Fprint(w, `{"data":{"ciphertext":"vault:v3:opaque"}}`)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string][]byte{"plaintext": envelope([]byte("plain"), []byte("binding"))}})
	}))
	defer s.Close()
	var c config
	_ = json.Unmarshal(publicConfig(s.URL, "token"), &c)
	c.Namespace = "team"
	public, _ := json.Marshal(c)
	store, e := open(ctx, public, []byte("provider-credential"))
	if e != nil {
		t.Fatal(e)
	}
	defer store.(*keystore).client.CloseIdleConnections()
	id, e := store.Identity(ctx)
	if e != nil || id.Name != "transit/cluster" || id.Version != 2 || id.MinDecryptVersion != 1 || !id.Rotatable {
		t.Fatalf("identity: %v", e)
	}
	wrapped, e := store.Wrap(ctx, []byte("plain"), []byte("binding"))
	if e != nil {
		t.Fatal(e)
	}
	plain, e := store.Unwrap(ctx, wrapped, []byte("binding"))
	if e != nil || string(plain) != "plain" {
		t.Fatalf("unwrap: %v", e)
	}
	rewrapped, e := store.Rewrap(ctx, wrapped, []byte("binding"))
	if e != nil || string(rewrapped) != "vault:v3:opaque" {
		t.Fatalf("rewrap: %v", e)
	}
	d, e := store.Delegate(ctx, wrapped, []byte("binding"), time.Minute)
	if e != nil || !d.ExpiresAt.Equal(created.Add(time.Minute)) {
		t.Fatalf("delegate: %v", e)
	}
	plain, e = redeem(ctx, public, d.Handle, []byte("binding"))
	if e != nil || string(plain) != "plain" {
		t.Fatalf("redeem: %v", e)
	}
	if len(seen) != 6 {
		t.Fatalf("exercised %d paths, expected 6", len(seen))
	}
}

func TestAppRoleRelogin(t *testing.T) {
	logins, calls := 0, 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/auth/approle/login" {
			logins++
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["role_id"] != "public-role" || body["secret_id"] != "synthetic-id" || r.Header.Get("X-Vault-Token") != "" {
				t.Error("login shape")
			}
			fmt.Fprintf(w, `{"auth":{"client_token":"session-%d"}}`, logins)
			return
		}
		calls++
		if calls == 1 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Header.Get("X-Vault-Token") != "session-2" {
			t.Error("cached session not used")
		}
		fmt.Fprint(w, `{"data":{"type":"aes128-gcm96","latest_version":1}}`)
	}))
	defer s.Close()
	k, e := open(context.Background(), publicConfig(s.URL, "approle"), []byte("synthetic-id"))
	if e != nil {
		t.Fatal(e)
	}
	defer k.(*keystore).client.CloseIdleConnections()
	for range 2 {
		if _, e = k.Identity(context.Background()); e != nil {
			t.Fatal(e)
		}
	}
	if logins != 2 || calls != 3 {
		t.Fatalf("login/cache counts %d/%d", logins, calls)
	}
}

func TestErrorsAndMalformedResponses(t *testing.T) {
	for _, tc := range []struct {
		status int
		path   string
		spent  bool
		want   error
	}{
		{500, "transit/decrypt/cluster", false, kms.ErrUnreachable}, {503, "sys/wrapping/unwrap", true, kms.ErrUnreachable},
		{401, "transit/decrypt/cluster", false, kms.ErrDenied}, {403, "transit/encrypt/cluster", false, kms.ErrDenied},
		{400, "transit/decrypt/cluster", false, kms.ErrKeyMismatch}, {400, "transit/rewrap/cluster", false, kms.ErrKeyMismatch},
		{400, "sys/wrapping/unwrap", true, kms.ErrDelegationSpent}, {403, "sys/wrapping/lookup", true, kms.ErrDelegationSpent},
		{404, "transit/keys/cluster", false, kms.ErrInvalidConfig},
		{404, "auth/approle/login", false, kms.ErrInvalidConfig},
	} {
		t.Run(fmt.Sprintf("%d-%s", tc.status, tc.path), func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, "sensitive-response-material")
			}))
			defer s.Close()
			k, e := newStore(publicConfig(s.URL, "token"))
			if e != nil {
				t.Fatal(e)
			}
			defer k.client.CloseIdleConnections()
			_, _, e = k.request(context.Background(), "POST", tc.path, "synthetic-credential", nil, 0, tc.spent)
			if !errors.Is(e, tc.want) || strings.Contains(e.Error(), "sensitive") {
				t.Fatalf("mapping: %v", e)
			}
		})
	}
	for _, body := range []string{`not json`, strings.Repeat("x", (1<<20)+1)} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, body) }))
		k, _ := newStore(publicConfig(s.URL, "token"))
		_, _, e := k.request(context.Background(), "GET", "transit/keys/cluster", "synthetic", nil, 0, false)
		if !errors.Is(e, kms.ErrUnreachable) {
			t.Fatalf("invalid response: %v", e)
		}
		k.client.CloseIdleConnections()
		s.Close()
	}
	s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	address := s.URL
	s.Close()
	k, _ := newStore(publicConfig(address, "token"))
	_, _, e := k.request(context.Background(), "GET", "transit/keys/cluster", "synthetic", nil, 0, false)
	if !errors.Is(e, kms.ErrUnreachable) || strings.Contains(e.Error(), address) {
		t.Fatalf("transport error: %v", e)
	}
}

func TestMissingTransitKeyResponse(t *testing.T) {
	for _, tc := range []struct {
		body string
		want error
	}{
		{`{"errors":["encryption key not found"]}`, kms.ErrKeyNotFound},
		{`{"errors":["ciphertext or signature version is invalid"]}`, kms.ErrKeyMismatch},
		{`{"errors":["sensitive encryption key not found material"]}`, kms.ErrKeyMismatch},
		{`not json`, kms.ErrKeyMismatch},
		{`{"errors":["encryption key not found"],"padding":"` + strings.Repeat("x", 8<<10) + `"}`, kms.ErrKeyMismatch},
	} {
		for _, operation := range []string{"decrypt", "rewrap"} {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprint(w, tc.body)
			}))
			k, err := newStore(publicConfig(s.URL, "token"))
			if err != nil {
				t.Fatal(err)
			}
			_, _, err = k.request(t.Context(), "POST", k.path(operation), "synthetic", nil, 0, false)
			k.client.CloseIdleConnections()
			s.Close()
			if !errors.Is(err, tc.want) || strings.Contains(err.Error(), "sensitive") {
				t.Fatalf("%s classification: %v", operation, err)
			}
		}
	}
}

func TestMissingTransitKeyReadResponse(t *testing.T) {
	for _, tc := range []struct {
		name, method, path, body string
		want                     error
	}{
		{"missing key", "GET", "transit/keys/cluster", `{"errors":[]}`, kms.ErrKeyNotFound},
		{"unsupported mount", "GET", "transit/keys/cluster", `{"errors":["no handler for route \"transit/keys/cluster\". route entry not found."]}`, kms.ErrInvalidConfig},
		{"proxy HTML", "GET", "transit/keys/cluster", `<html><body>404 Not Found</body></html>`, kms.ErrInvalidConfig},
		{"no errors field", "GET", "transit/keys/cluster", `{}`, kms.ErrInvalidConfig},
		{"null errors", "GET", "transit/keys/cluster", `{"errors":null}`, kms.ErrInvalidConfig},
		{"wrong method", "POST", "transit/keys/cluster", `{"errors":[]}`, kms.ErrInvalidConfig},
		{"wrong operation", "GET", "transit/decrypt/cluster", `{"errors":[]}`, kms.ErrInvalidConfig},
		{"wrong mount", "GET", "other/keys/cluster", `{"errors":[]}`, kms.ErrInvalidConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprint(w, tc.body)
			}))
			defer s.Close()
			k, err := newStore(publicConfig(s.URL, "token"))
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			_, _, err = k.request(t.Context(), tc.method, tc.path, "synthetic", nil, 0, false)
			if !errors.Is(err, tc.want) {
				t.Fatalf("classification: %v, want %v", err, tc.want)
			}
			if tc.want == kms.ErrKeyNotFound {
				var missing *kms.KeyNotFoundError
				if !errors.As(err, &missing) || missing.Name != "transit/cluster" {
					t.Fatalf("missing public key name: %v", err)
				}
			}
		})
	}
}

func TestFailClosed(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		run        func(kms.Keystore, json.RawMessage) error
		want       error
	}{
		{"non-aead", `{"data":{"type":"rsa-2048","latest_version":1}}`, func(k kms.Keystore, _ json.RawMessage) error { _, e := k.Identity(context.Background()); return e }, kms.ErrInvalidConfig},
		{"invalid-plain", `{"data":{"plaintext":"cGxhaW4="}}`, func(k kms.Keystore, _ json.RawMessage) error {
			_, e := k.Unwrap(context.Background(), nil, nil)
			return e
		}, kms.ErrKeyMismatch},
		{"missing-ciphertext", `{}`, func(k kms.Keystore, _ json.RawMessage) error {
			_, e := k.Wrap(context.Background(), nil, nil)
			return e
		}, kms.ErrUnreachable},
		{"unwrapped-delegate", `{"data":{"plaintext":"cGxhaW4="}}`, func(k kms.Keystore, _ json.RawMessage) error {
			_, e := k.Delegate(context.Background(), nil, nil, time.Minute)
			return e
		}, kms.ErrUnreachable},
		{"wrong-origin", `{"data":{"creation_path":"other/decrypt/cluster"}}`, func(_ kms.Keystore, p json.RawMessage) error {
			_, e := redeem(context.Background(), p, []byte("one-shot"), nil)
			return e
		}, kms.ErrKeyMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, tc.body) }))
			defer s.Close()
			p := publicConfig(s.URL, "token")
			k, _ := open(context.Background(), p, []byte("synthetic"))
			defer k.(*keystore).client.CloseIdleConnections()
			if e := tc.run(k, p); !errors.Is(e, tc.want) {
				t.Fatalf("fail closed: %v", e)
			}
		})
	}
}

func TestTLSRoots(t *testing.T) {
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":{"type":"chacha20-poly1305","latest_version":1}}`)
	}))
	defer s.Close()
	var c config
	_ = json.Unmarshal(publicConfig(s.URL, "token"), &c)
	c.CAPEM = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}))
	p, _ := json.Marshal(c)
	k, e := open(context.Background(), p, []byte("synthetic"))
	if e != nil {
		t.Fatal(e)
	}
	defer k.(*keystore).client.CloseIdleConnections()
	if _, e = k.Identity(context.Background()); e != nil {
		t.Fatal(e)
	}
	if k.(*keystore).client.Transport.(*http.Transport).TLSClientConfig.MinVersion != 0x0303 {
		t.Fatal("TLS minimum not 1.2")
	}
}

func TestEnvelopeBindingAndZeroing(t *testing.T) {
	key, aad := []byte("synthetic-root"), []byte("cluster-binding")
	for _, tc := range []struct {
		name   string
		b, aad []byte
		want   error
	}{
		{"valid", envelope(key, aad), aad, nil},
		{"empty-binding", envelope(key, nil), nil, nil},
		{"wrong-binding", envelope(key, aad), []byte("other-cluster"), kms.ErrKeyMismatch},
		{"bad-magic", []byte("other-format"), aad, kms.ErrKeyMismatch},
		{"short", []byte("kkw1"), aad, kms.ErrKeyMismatch},
		{"bad-length", []byte("kkw1\xff"), aad, kms.ErrKeyMismatch},
		{"oversized-length", []byte("kkw1\x7fsmall"), aad, kms.ErrKeyMismatch},
		{"missing-key", envelope(nil, aad), aad, kms.ErrKeyMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r response
			r.Data.Plaintext = tc.b
			got, err := plaintext(r, nil, tc.aad)
			if !errors.Is(err, tc.want) {
				t.Fatalf("envelope validation: %v", err)
			}
			if err == nil && string(got) != string(key) {
				t.Fatal("wrong returned key")
			}
			for _, b := range tc.b {
				if b != 0 {
					t.Fatal("envelope buffer not zeroed")
				}
			}
		})
	}
}

func TestCloseClearsCredentials(t *testing.T) {
	store, err := open(t.Context(), publicConfig("https://kms.example", "token"), []byte("test-credential"))
	if err != nil {
		t.Fatal(err)
	}
	k := store.(*keystore)
	credential, token := k.credential, k.token
	if err := k.Close(); err != nil {
		t.Fatal(err)
	}
	for _, b := range append(credential, token...) {
		if b != 0 {
			t.Fatal("credential retained after close")
		}
	}
	if _, err := k.Identity(t.Context()); !errors.Is(err, kms.ErrDenied) {
		t.Fatal("closed keystore remained usable")
	}
	if err := k.Close(); err != nil {
		t.Fatal(err)
	}
}
