// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package agent

import "context"

// EncryptionRuntime is what engine runners see of the member's at-rest
// encryption state (ADR 0071). Node.Encryption returns nil for unencrypted
// clusters. Engine runners must not start database processes while Ready is
// false; the agent also enforces this before every start.
//
// Key material returned here is owned by the caller: zero it with
// encryption.Zero when done, never log it, never write it to disk except as
// the engine's own encrypted output.
type EncryptionRuntime interface {
	// Ready reports that every keyring entry is unlocked and the broker serves.
	Ready() bool
	// BrokerURL is the broker base URL, e.g. "https://127.0.0.1:8215".
	BrokerURL() string
	// CAFile is the absolute path of the broker CA certificate (public).
	CAFile() string
	// TokenFile is the absolute path of the per-unlock broker token file.
	TokenFile() string
	// Token returns the current broker token for engines that need it inline
	// (MySQL component_keyring_vault configuration).
	Token() string
	// ActiveEntry is the keyring entry for new backups of this cluster.
	ActiveEntry() string
	// BackupKey derives the 32-byte key for an encryption.Purpose* from a
	// keyring entry ("" = active entry).
	BackupKey(entry, purpose string) ([]byte, error)
	// EngineKey returns the decrypted data map of one engine-key version held
	// by the broker, including soft-deleted versions (version 0 = latest).
	// Used by agent-side decryption of engine artifacts (MySQL binary logs).
	EngineKey(mount, path string, version int) (map[string]any, bool)
}

// ContextEncryptionRuntime supports cancellable fetch-on-miss engine-key reads.
type ContextEncryptionRuntime interface {
	EncryptionRuntime
	EngineKeyContext(context.Context, string, string, int) (map[string]any, bool)
}
