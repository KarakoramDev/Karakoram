// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package agentapi

import (
	"encoding/json"
	"time"
)

// Encryption-at-rest wire contract between member agents and the control
// plane (ADR 0071). EncryptionConfig travels in MemberConfig and is cached on
// the member, so it carries no secret: no wrapped or plaintext keys, no KMS
// credential. Key material moves only through the unlock and KV endpoints
// below, is never cached on disk by the agent, and is excluded from logs.
const (
	EncryptionUnlockPath   = "/internal/agent/v1/encryption/unlock"
	EncryptionKVPath       = "/internal/agent/v1/encryption/kv"
	EncryptionKVDeletePath = "/internal/agent/v1/encryption/kv/delete"
	EncryptionKVPathsPath  = "/internal/agent/v1/encryption/paths"
)

// Error codes returned in the JSON error body of the encryption endpoints.
const (
	// EncryptionErrLocked: manual mode and no delegation is pending (HTTP 423).
	EncryptionErrLocked = "locked"
	// EncryptionErrKMSUnreachable: the control plane could not reach the KMS (HTTP 424).
	EncryptionErrKMSUnreachable = "kms_unreachable"
	// EncryptionErrKMSDenied: the KMS rejected the stored or supplied credential (HTTP 424).
	EncryptionErrKMSDenied = "kms_denied"
	// EncryptionErrKMSKeyNotFound identifies an absent Transit key (private HTTP 424).
	EncryptionErrKMSKeyNotFound = "kms_key_not_found"
	// EncryptionErrConflict: KV version or check-and-set conflict (HTTP 409).
	EncryptionErrConflict = "conflict"
	// EncryptionErrNotEncrypted: the member's cluster is not encrypted (HTTP 404).
	EncryptionErrNotEncrypted = "not_encrypted"
)

// EncryptionConfig is the non-secret encryption configuration of a member.
type EncryptionConfig struct {
	// Mode is "automatic" or "manual".
	Mode string `json:"mode"`
	// ClusterUID is the immutable cluster identity bound into derivations.
	ClusterUID string `json:"clusterUid"`
	// KMS is the plugin type and its public configuration, used by Redeem.
	KMS EncryptionKMS `json:"kms"`
	// Keyring lists every entry the member must unlock; Active is the entry
	// used for new engine-key records and backups of this cluster.
	Keyring []EncryptionKeyringEntry `json:"keyring"`
	Active  string                   `json:"active"`
}

// EncryptionKMS identifies the plugin and its public configuration.
type EncryptionKMS struct {
	Type   string          `json:"type"`
	Public json.RawMessage `json:"public"`
}

// EncryptionKeyringEntry is a public description of one wrapped CRK.
type EncryptionKeyringEntry struct {
	ID string `json:"id"`
	// ClusterUID is the identity the entry is bound to; for entries imported
	// from a restore source it is the source cluster's identity.
	ClusterUID string `json:"clusterUid"`
	KCV        string `json:"kcv"`
}

// EncryptionUnlockRequest asks for delegations for the listed keyring entries.
type EncryptionUnlockRequest struct {
	Entries []string `json:"entries"`
	Session string   `json:"session,omitempty"`
}

// EncryptionUnlockResponse carries one single-use delegation per entry.
type EncryptionUnlockResponse struct {
	Delegations []EncryptionDelegation `json:"delegations"`
}

// EncryptionDelegation is secret: redeem it once and drop it.
type EncryptionDelegation struct {
	Entry     string    `json:"entry"`
	Handle    []byte    `json:"handle"`
	ExpiresAt time.Time `json:"expiresAt"`
}

// EncryptionKVRecord is one sealed engine-key version. Sealed is
// encryption.SealRecord output; the control plane cannot open it.
type EncryptionKVRecord struct {
	Mount     string     `json:"mount"`
	Path      string     `json:"path"`
	Version   int        `json:"version"`
	Entry     string     `json:"entry"`
	Sealed    []byte     `json:"sealed"`
	CreatedAt time.Time  `json:"createdAt"`
	DeletedAt *time.Time `json:"deletedAt,omitempty"`
}

// EncryptionKVList is the response of GET EncryptionKVPath. Optional query
// parameters mount and path narrow it to one path (all versions).
type EncryptionKVList struct {
	Records []EncryptionKVRecord `json:"records"`
}

// EncryptionKVPaths is the authoritative mount catalogue, including retained
// tombstones and imported owners. No key material is returned.
type EncryptionKVPaths struct {
	Paths []string `json:"paths"`
}

// EncryptionKVPut stores Version of Mount/Path. Version must be exactly the
// current version + 1; CAS, when set, must equal the current version (0 for
// "must not exist"). The control plane rejects anything else with conflict.
type EncryptionKVPut struct {
	Mount   string `json:"mount"`
	Path    string `json:"path"`
	Version int    `json:"version"`
	CAS     *int   `json:"cas,omitempty"`
	Entry   string `json:"entry"`
	Sealed  []byte `json:"sealed"`
}

// EncryptionKVDelete soft-deletes versions (empty = latest). Records are
// tombstoned, never erased, because backups and archives reference them.
type EncryptionKVDelete struct {
	Mount    string `json:"mount"`
	Path     string `json:"path"`
	Versions []int  `json:"versions,omitempty"`
}

// EncryptionStatus is the member-local encryption state in Status.
type EncryptionStatus struct {
	// Session identifies this agent process for manual-unlock delegation binding.
	Session string `json:"session,omitempty"`
	// State is one of encryption.State*.
	State string `json:"state"`
	// Reason is a short, secret-free explanation for non-Unlocked states.
	Reason string `json:"reason,omitempty"`
	// Unlocked lists keyring entry IDs held in memory.
	Unlocked []string `json:"unlocked,omitempty"`
	// BrokerReady reports that the loopback key broker is serving.
	BrokerReady bool      `json:"brokerReady"`
	Since       time.Time `json:"since"`
}
