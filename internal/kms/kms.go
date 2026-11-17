// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

// Package kms is the key-management plugin seam for encryption at rest
// (ADR 0071). A plugin wraps and unwraps cluster root keys with a key that
// never leaves an external KMS. It has two halves: the control-plane half
// (Open → Keystore) and the member-agent half (Redeem). Plugins never see
// engine keys, the agent key broker, or backups.
package kms

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Errors a plugin returns so the control plane can classify failures without
// parsing messages. Wrap them with fmt.Errorf("...: %w", ErrX); messages must
// never contain credentials, plaintext keys or wrapped blobs.
var (
	// ErrUnsupported marks an optional capability the plugin does not offer.
	ErrUnsupported = errors.New("kms: operation not supported by this plugin")
	// ErrUnreachable marks transport failures, timeouts and KMS 5xx responses.
	ErrUnreachable = errors.New("kms: KMS unreachable")
	// ErrDenied marks authentication or authorization failures (401/403).
	ErrDenied = errors.New("kms: KMS denied the request")
	// ErrKeyNotFound marks a configured KMS key that does not exist.
	ErrKeyNotFound = errors.New("kms: key not found")
	// ErrInvalidConfig marks a public configuration or credential that cannot be used.
	ErrInvalidConfig = errors.New("kms: invalid configuration")
	// ErrDelegationSpent marks a delegation that was already redeemed or expired.
	ErrDelegationSpent = errors.New("kms: delegation already redeemed or expired")
	// ErrKeyMismatch marks a wrapped blob the KMS refused to decrypt with this key
	// or associated data (wrong key, wrong cluster binding, tampered blob).
	ErrKeyMismatch = errors.New("kms: wrapped key does not match KMS key or binding")
)

// KeyNotFoundError carries only the configured public key name, never a KMS diagnostic.
type KeyNotFoundError struct {
	Name string
}

func (e *KeyNotFoundError) Error() string { return ErrKeyNotFound.Error() }
func (e *KeyNotFoundError) Unwrap() error { return ErrKeyNotFound }

// KeyIdentity names the KMS key that wraps cluster root keys. It is public.
type KeyIdentity struct {
	// Name is the plugin-specific key name, e.g. "transit/karakoram".
	Name string `json:"name"`
	// Version is the newest key version used for Wrap and Rewrap.
	Version int `json:"version"`
	// MinDecryptVersion is the oldest version the KMS still decrypts, 0 if unknown.
	MinDecryptVersion int `json:"minDecryptVersion,omitempty"`
	// Rotatable reports whether Rewrap is supported.
	Rotatable bool `json:"rotatable"`
}

// Delegation is a one-shot, short-lived handle the control plane gives a
// member agent so the agent can obtain one plaintext key directly from the
// KMS. The control plane cannot read the result. Handle is secret material
// with the lifetime of ExpiresAt; never persist or log it.
type Delegation struct {
	Handle    []byte    `json:"handle"`
	ExpiresAt time.Time `json:"expiresAt"`
}

// Keystore is an opened KMS provider on the control plane.
type Keystore interface {
	// Close clears credentials and releases idle connections.
	Close() error
	// Identity reports the key identity and doubles as the health probe.
	Identity(ctx context.Context) (KeyIdentity, error)
	// Wrap encrypts plaintext under the newest key version, binding aad.
	Wrap(ctx context.Context, plaintext, aad []byte) ([]byte, error)
	// Unwrap decrypts a wrapped blob. The control plane calls it only for the
	// create-time escrow check; callers must zero the result.
	Unwrap(ctx context.Context, wrapped, aad []byte) ([]byte, error)
	// Rewrap re-encrypts under the newest key version without exposing
	// plaintext to the caller. ErrUnsupported if the KMS cannot.
	Rewrap(ctx context.Context, wrapped, aad []byte) ([]byte, error)
	// Delegate returns a one-shot handle that Plugin.Redeem turns into the
	// plaintext of wrapped. ErrUnsupported if the KMS cannot delegate.
	Delegate(ctx context.Context, wrapped, aad []byte, ttl time.Duration) (Delegation, error)
}

// Plugin is one KMS implementation. Register it from its own package's init
// and import that package from internal/kms/plugins.
type Plugin struct {
	// Type is the stable lowercase identifier stored in KMS provider records.
	Type string
	// Description is a one-line human description for listings.
	Description string
	// Normalize validates the public configuration and returns its canonical
	// JSON. Public configuration must not contain secrets; it is returned by
	// the API and delivered to member agents.
	Normalize func(public json.RawMessage) (json.RawMessage, error)
	// ValidateCredential checks a credential's shape (not its validity at the KMS).
	ValidateCredential func(credential []byte) error
	// Open connects the control-plane half with a credential. The credential
	// is either the stored automatic-mode credential or a one-time manual
	// credential; the plugin must not retain it beyond the Keystore's lifetime.
	Open func(ctx context.Context, public json.RawMessage, credential []byte) (Keystore, error)
	// Redeem runs on the member agent: it turns a Delegation handle into the
	// plaintext key using only the public configuration. It must authenticate
	// the supplied aad binding, returning ErrKeyMismatch on mismatch.
	// Callers zero the result.
	Redeem func(ctx context.Context, public json.RawMessage, handle, aad []byte) ([]byte, error)
}

var (
	mu      sync.RWMutex
	plugins = map[string]Plugin{}
)

// Register adds a plugin. It panics on an invalid or duplicate registration
// because registration happens from init.
func Register(p Plugin) {
	if p.Type == "" || p.Normalize == nil || p.ValidateCredential == nil || p.Open == nil || p.Redeem == nil {
		panic(fmt.Sprintf("kms: incomplete plugin registration %q", p.Type))
	}
	mu.Lock()
	defer mu.Unlock()
	if _, ok := plugins[p.Type]; ok {
		panic(fmt.Sprintf("kms: duplicate plugin %q", p.Type))
	}
	plugins[p.Type] = p
}

// Lookup returns a registered plugin.
func Lookup(typ string) (Plugin, bool) {
	mu.RLock()
	defer mu.RUnlock()
	p, ok := plugins[typ]
	return p, ok
}

// Types lists registered plugin types in sorted order.
func Types() []string {
	mu.RLock()
	defer mu.RUnlock()
	out := make([]string, 0, len(plugins))
	for t := range plugins {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}
