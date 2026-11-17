// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

// Package vault implements the Vault and OpenBao Transit KMS plugin.
package vault

import (
	"bytes"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/kms"
)

type config struct {
	Address       string `json:"address"`
	TransitMount  string `json:"transitMount"`
	KeyName       string `json:"keyName"`
	Namespace     string `json:"namespace,omitempty"`
	CAPEM         string `json:"caPEM,omitempty"`
	TLSServerName string `json:"tlsServerName,omitempty"`
	Auth          string `json:"auth"`
	AppRoleMount  string `json:"approleMount,omitempty"`
	RoleID        string `json:"roleId,omitempty"`
}

var segment = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

func init() {
	kms.Register(kms.Plugin{Type: "vault", Description: "Vault or OpenBao Transit", Normalize: normalize, ValidateCredential: validateCredential, Open: open, Redeem: redeem})
}

func invalid() error { return fmt.Errorf("vault: %w", kms.ErrInvalidConfig) }

func parse(public json.RawMessage) (config, error) {
	var c config
	d := json.NewDecoder(bytes.NewReader(public))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF {
		return c, invalid()
	}
	u, err := url.Parse(c.Address)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") || u.Opaque != "" {
		return c, invalid()
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost")) {
		return c, invalid()
	}
	c.Address = strings.TrimRight(c.Address, "/")
	if c.TransitMount == "" {
		c.TransitMount = "transit"
	}
	if !validMount(c.TransitMount) || !segment.MatchString(c.KeyName) || strings.ContainsAny(c.Namespace+c.TLSServerName, "\r\n") {
		return c, invalid()
	}
	switch c.Auth {
	case "token":
		if c.RoleID != "" || c.AppRoleMount != "" {
			return c, invalid()
		}
	case "approle":
		if c.AppRoleMount == "" {
			c.AppRoleMount = "approle"
		}
		if !validMount(c.AppRoleMount) || validateCredential([]byte(c.RoleID)) != nil {
			return c, invalid()
		}
	default:
		return c, invalid()
	}
	if c.CAPEM != "" {
		p := x509.NewCertPool()
		if !p.AppendCertsFromPEM([]byte(c.CAPEM)) {
			return c, invalid()
		}
	}
	return c, nil
}

func validMount(s string) bool {
	for _, part := range strings.Split(s, "/") {
		if !segment.MatchString(part) {
			return false
		}
	}
	return true
}

func normalize(public json.RawMessage) (json.RawMessage, error) {
	c, err := parse(public)
	if err != nil {
		return nil, err
	}
	return json.Marshal(c)
}

func validateCredential(b []byte) error {
	if len(b) == 0 || len(b) > 16384 {
		return invalid()
	}
	for _, c := range b {
		if c <= 32 || c >= 127 {
			return invalid()
		}
	}
	return nil
}

type keystore struct {
	cfg        config
	client     *http.Client
	mu         sync.Mutex
	credential []byte
	token      []byte
	closed     bool
}

func newStore(public json.RawMessage) (*keystore, error) {
	c, err := parse(public)
	if err != nil {
		return nil, err
	}
	t := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: c.TLSServerName}
	if c.CAPEM != "" {
		t.RootCAs = x509.NewCertPool()
		t.RootCAs.AppendCertsFromPEM([]byte(c.CAPEM))
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = t
	transport.ResponseHeaderTimeout = 10 * time.Second
	return &keystore{cfg: c, client: &http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func open(_ context.Context, public json.RawMessage, credential []byte) (kms.Keystore, error) {
	if err := validateCredential(credential); err != nil {
		return nil, err
	}
	k, err := newStore(public)
	if err != nil {
		return nil, err
	}
	k.credential = bytes.Clone(credential)
	if k.cfg.Auth == "token" {
		k.token = bytes.Clone(credential)
	}
	return k, nil
}

func (k *keystore) Close() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	clear(k.credential)
	clear(k.token)
	k.credential, k.token = nil, nil
	k.closed = true
	k.client.CloseIdleConnections()
	return nil
}

// credentialBytes owns JSON string credentials in erasable memory.
type credentialBytes []byte

func (b *credentialBytes) UnmarshalJSON(raw []byte) error {
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return err
	}
	*b = append((*b)[:0], text...)
	return nil
}

type response struct {
	Data struct {
		Type                 string `json:"type"`
		LatestVersion        int    `json:"latest_version"`
		MinDecryptionVersion int    `json:"min_decryption_version"`
		Ciphertext           string `json:"ciphertext"`
		Plaintext            []byte `json:"plaintext"`
		CreationPath         string `json:"creation_path"`
	} `json:"data"`
	Auth struct {
		ClientToken credentialBytes `json:"client_token"`
	} `json:"auth"`
	WrapInfo struct {
		Token        credentialBytes `json:"token"`
		TTL          int             `json:"ttl"`
		CreationTime time.Time       `json:"creation_time"`
		CreationPath string          `json:"creation_path"`
	} `json:"wrap_info"`
}

// request discards upstream diagnostics after bounded classification: they may contain secrets.
func (k *keystore) request(ctx context.Context, method, path, token string, body any, ttl time.Duration, spent bool) (response, int, error) {
	var out response
	var input []byte
	if body != nil {
		var err error
		input, err = json.Marshal(body)
		if err != nil {
			return out, 0, invalid()
		}
	}
	defer clear(input)
	req, err := http.NewRequestWithContext(ctx, method, k.cfg.Address+"/v1/"+path, bytes.NewReader(input))
	if err != nil {
		return out, 0, invalid()
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Vault-Token", token)
	defer req.Header.Del("X-Vault-Token")
	if k.cfg.Namespace != "" {
		req.Header.Set("X-Vault-Namespace", k.cfg.Namespace)
	}
	if ttl > 0 {
		req.Header.Set("X-Vault-Wrap-TTL", ttl.String())
	}
	r, err := k.client.Do(req)
	if err != nil {
		return out, 0, fmt.Errorf("vault: %w", kms.ErrUnreachable)
	}
	defer r.Body.Close()
	status := r.StatusCode
	if status < 200 || status >= 300 {
		kind := kms.ErrInvalidConfig
		switch {
		case status >= 500:
			kind = kms.ErrUnreachable
		case spent && (status == 400 || status == 401 || status == 403):
			kind = kms.ErrDelegationSpent
		case status == 401 || status == 403:
			kind = kms.ErrDenied
		case k.missingKeyResponse(r.Body, method, path, status):
			kind = kms.ErrKeyNotFound
		case status == 400 && (strings.Contains(path, "/decrypt/") || strings.Contains(path, "/rewrap/")):
			kind = kms.ErrKeyMismatch
		}
		if kind == kms.ErrKeyNotFound {
			return out, status, &kms.KeyNotFoundError{Name: k.cfg.TransitMount + "/" + k.cfg.KeyName}
		}
		return out, status, fmt.Errorf("vault: %w", kind)
	}
	const maxResponse = 1 << 20
	if status == http.StatusNoContent {
		return out, status, nil
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, maxResponse+1))
	defer clear(b)
	if err != nil || len(b) > maxResponse || json.Unmarshal(b, &out) != nil {
		clear(out.Data.Plaintext)
		clear(out.Auth.ClientToken)
		clear(out.WrapInfo.Token)
		return out, status, fmt.Errorf("vault: invalid KMS response: %w", kms.ErrUnreachable)
	}
	return out, status, nil
}

// Only exact public Transit error strings are recognized; no upstream text escapes.
func (k *keystore) missingKeyResponse(body io.Reader, method, path string, status int) bool {
	readKey := method == http.MethodGet && path == k.path("keys") && status == http.StatusNotFound
	decryptKey := method == http.MethodPost && (path == k.path("decrypt") || path == k.path("rewrap")) && status == http.StatusBadRequest
	if !readKey && !decryptKey {
		return false
	}
	b, err := io.ReadAll(io.LimitReader(body, (8<<10)+1))
	defer clear(b)
	var diagnostic struct {
		Errors []string `json:"errors"`
	}
	if err != nil || len(b) > 8<<10 || json.Unmarshal(b, &diagnostic) != nil {
		return false
	}
	// A missing key's read endpoint returns {"errors":[]}; an absent mount
	// instead reports "no handler for route". Do not infer absence from 404.
	if readKey {
		return diagnostic.Errors != nil && len(diagnostic.Errors) == 0
	}
	return len(diagnostic.Errors) == 1 && diagnostic.Errors[0] == "encryption key not found"
}

func (k *keystore) call(ctx context.Context, method, path string, body any, ttl time.Duration) (response, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.closed {
		return response{}, kms.ErrDenied
	}
	for attempt := range 2 {
		if len(k.token) == 0 {
			r, _, err := k.request(ctx, "POST", "auth/"+k.cfg.AppRoleMount+"/login", "", map[string]string{"role_id": k.cfg.RoleID, "secret_id": string(k.credential)}, 0, false)
			defer clear(r.Auth.ClientToken)
			if err != nil {
				return response{}, err
			}
			if validateCredential(r.Auth.ClientToken) != nil {
				return response{}, fmt.Errorf("vault: invalid login response: %w", kms.ErrDenied)
			}
			k.token = bytes.Clone(r.Auth.ClientToken)
		}
		r, status, err := k.request(ctx, method, path, string(k.token), body, ttl, false)
		if status == 403 && k.cfg.Auth == "approle" && attempt == 0 {
			clear(k.token)
			k.token = nil
			continue
		}
		return r, err
	}
	return response{}, fmt.Errorf("vault: %w", kms.ErrDenied)
}

func (k *keystore) path(op string) string { return k.cfg.TransitMount + "/" + op + "/" + k.cfg.KeyName }

func (k *keystore) Identity(ctx context.Context) (kms.KeyIdentity, error) {
	r, err := k.call(ctx, "GET", k.path("keys"), nil, 0)
	if err != nil {
		return kms.KeyIdentity{}, err
	}
	switch r.Data.Type {
	case "aes256-gcm96", "aes128-gcm96", "chacha20-poly1305":
	default:
		return kms.KeyIdentity{}, invalid()
	}
	if r.Data.LatestVersion < 1 || r.Data.MinDecryptionVersion < 0 {
		return kms.KeyIdentity{}, invalid()
	}
	return kms.KeyIdentity{Name: k.cfg.TransitMount + "/" + k.cfg.KeyName, Version: r.Data.LatestVersion, MinDecryptVersion: r.Data.MinDecryptionVersion, Rotatable: true}, nil
}

// Transit rewrap does not preserve native associated_data on supported servers.
// Bind the caller's aad inside the authenticated plaintext instead. Rewrap then
// remains entirely inside the KMS; only escrow and the redeeming agent decode it.
func envelope(key, aad []byte) []byte {
	b := make([]byte, 0, 4+binary.MaxVarintLen64+len(aad)+len(key))
	b = append(b, "kkw1"...)
	b = binary.AppendUvarint(b, uint64(len(aad)))
	b = append(b, aad...)
	return append(b, key...)
}

func (k *keystore) Wrap(ctx context.Context, key, aad []byte) ([]byte, error) {
	b := envelope(key, aad)
	defer clear(b)
	r, err := k.call(ctx, "POST", k.path("encrypt"), map[string][]byte{"plaintext": b}, 0)
	return ciphertext(r, err)
}
func ciphertext(r response, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	if r.Data.Ciphertext == "" {
		return nil, fmt.Errorf("vault: invalid ciphertext response: %w", kms.ErrUnreachable)
	}
	return []byte(r.Data.Ciphertext), nil
}
func plaintext(r response, err error, aad []byte) ([]byte, error) {
	b := r.Data.Plaintext
	defer clear(b)
	if err != nil {
		return nil, err
	}
	if len(b) < 5 || string(b[:4]) != "kkw1" {
		return nil, fmt.Errorf("vault: invalid key envelope: %w", kms.ErrKeyMismatch)
	}
	size, n := binary.Uvarint(b[4:])
	if n <= 0 || size >= uint64(len(b)-4-n) {
		return nil, fmt.Errorf("vault: invalid key envelope: %w", kms.ErrKeyMismatch)
	}
	binding := b[4+n : 4+n+int(size)]
	if subtle.ConstantTimeCompare(binding, aad) != 1 {
		return nil, fmt.Errorf("vault: key binding mismatch: %w", kms.ErrKeyMismatch)
	}
	return bytes.Clone(b[4+n+int(size):]), nil
}
func (k *keystore) Unwrap(ctx context.Context, wrapped, aad []byte) ([]byte, error) {
	r, err := k.call(ctx, "POST", k.path("decrypt"), map[string]string{"ciphertext": string(wrapped)}, 0)
	return plaintext(r, err, aad)
}
func (k *keystore) Rewrap(ctx context.Context, wrapped, aad []byte) ([]byte, error) {
	r, err := k.call(ctx, "POST", k.path("rewrap"), map[string]string{"ciphertext": string(wrapped)}, 0)
	return ciphertext(r, err)
}
func (k *keystore) Delegate(ctx context.Context, wrapped, aad []byte, ttl time.Duration) (kms.Delegation, error) {
	if ttl < time.Second {
		return kms.Delegation{}, invalid()
	}
	r, err := k.call(ctx, "POST", k.path("decrypt"), map[string]string{"ciphertext": string(wrapped)}, ttl)
	if err != nil {
		return kms.Delegation{}, err
	}
	defer clear(r.Data.Plaintext)
	defer clear(r.WrapInfo.Token)
	w := r.WrapInfo
	if validateCredential(w.Token) != nil || w.TTL <= 0 || w.CreationTime.IsZero() || w.CreationPath != k.path("decrypt") || len(r.Data.Plaintext) != 0 {
		return kms.Delegation{}, fmt.Errorf("vault: invalid delegation response: %w", kms.ErrUnreachable)
	}
	return kms.Delegation{Handle: bytes.Clone(w.Token), ExpiresAt: w.CreationTime.Add(time.Duration(w.TTL) * time.Second)}, nil
}

func redeem(ctx context.Context, public json.RawMessage, handle, aad []byte) ([]byte, error) {
	if validateCredential(handle) != nil {
		return nil, fmt.Errorf("vault: %w", kms.ErrDelegationSpent)
	}
	k, err := newStore(public)
	if err != nil {
		return nil, err
	}
	defer k.Close()
	r, _, err := k.request(ctx, "POST", "sys/wrapping/lookup", string(handle), nil, 0, true)
	if err != nil {
		return nil, err
	}
	if r.Data.CreationPath != k.path("decrypt") {
		return nil, fmt.Errorf("vault: unexpected delegation origin: %w", kms.ErrKeyMismatch)
	}
	r, _, err = k.request(ctx, "POST", "sys/wrapping/unwrap", string(handle), nil, 0, true)
	return plaintext(r, err, aad)
}
