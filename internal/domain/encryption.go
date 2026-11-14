// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package domain

import (
	"encoding/json"
	"time"
)

// EncryptionSpec is the immutable, create-time encryption-at-rest setting of a
// cluster (ADR 0071). Credential is write-only input for the manual-mode
// create-time escrow check; it is never persisted or returned.
type EncryptionSpec struct {
	Mode                string `json:"mode"`
	KMS                 string `json:"kms"`
	AcknowledgeDataLoss bool   `json:"acknowledgeDataLoss"`
	// UID is the server-assigned immutable encryption identity (random, public)
	// bound into key wraps and derivations; cluster names can be reused, UIDs not.
	UID string `json:"uid,omitempty"`
	// AcknowledgedBy/At record who accepted the data-loss warning.
	AcknowledgedBy string     `json:"acknowledgedBy,omitempty"`
	AcknowledgedAt *time.Time `json:"acknowledgedAt,omitempty"`
	Credential     []byte     `json:"-"`
}

// KMSProvider is a namespaced KMS configuration resource, stored like
// BackupStorage: public configuration in records.data, the optional
// automatic-mode credential sealed in records.secret.
type KMSProvider struct {
	Namespace   string          `json:"namespace,omitempty"`
	Name        string          `json:"name"`
	Type        string          `json:"type"`
	Config      json.RawMessage `json:"config"`
	Description string          `json:"description,omitempty"`
	// Credential enables automatic mode; nil for manual-only providers.
	Credential           []byte   `json:"-"`
	CredentialConfigured bool     `json:"credentialConfigured"`
	UsedBy               []string `json:"usedBy"`
	// Key is the last verified key identity.
	Key         *KMSKeyIdentity `json:"key,omitempty"`
	VerifiedAt  *time.Time      `json:"verifiedAt,omitempty"`
	VerifyError string          `json:"verifyError,omitempty"`
	CreatedAt   time.Time       `json:"createdAt"`
	UpdatedAt   time.Time       `json:"updatedAt"`
}

// KMSKeyIdentity mirrors kms.KeyIdentity in persisted and public state.
type KMSKeyIdentity struct {
	Name              string `json:"name"`
	Version           int    `json:"version"`
	MinDecryptVersion int    `json:"minDecryptVersion,omitempty"`
	Rotatable         bool   `json:"rotatable"`
}

// KeyringEntry is one wrapped cluster root key of a cluster's keyring.
// Wrapped is KMS ciphertext; it is never returned by the API.
type KeyringEntry struct {
	// ID is the original key ID, preserved across owners on import.
	ID string `json:"id"`
	// ClusterUID is the identity the wrap is bound to (encryption.WrapAAD).
	ClusterUID string `json:"clusterUid"`
	// Owner is the cluster UID whose keyring holds this entry. Imported
	// entries have Owner != ClusterUID.
	Owner       string         `json:"owner"`
	KMS         string         `json:"kms"`
	Key         KMSKeyIdentity `json:"key"`
	KCV         string         `json:"kcv"`
	Wrapped     []byte         `json:"-"`
	Imported    bool           `json:"imported,omitempty"`
	CreatedAt   time.Time      `json:"createdAt"`
	RewrappedAt *time.Time     `json:"rewrappedAt,omitempty"`
}

// ClusterEncryptionStatus is the public encryption block of ClusterStatus.
type ClusterEncryptionStatus struct {
	Mode string `json:"mode"`
	KMS  string `json:"kms"`
	// State is Unlocked, Locked (every data member locked), PartiallyLocked,
	// or KMSUnreachable.
	State         string            `json:"state"`
	LockedMembers []string          `json:"lockedMembers,omitempty"`
	Keys          []ClusterKeyState `json:"keys"`
	LastRotation  *KeyRotation      `json:"lastRotation,omitempty"`
}

// ClusterKeyState is the public identity of one keyring entry.
type ClusterKeyState struct {
	ID       string         `json:"id"`
	KMSKey   KMSKeyIdentity `json:"kmsKey"`
	KCV      string         `json:"kcv"`
	Imported bool           `json:"imported,omitempty"`
	Active   bool           `json:"active,omitempty"`
}

// KeyRotation records the most recent rotation operation outcome.
type KeyRotation struct {
	OperationID string    `json:"operationId"`
	Phase       string    `json:"phase"`
	At          time.Time `json:"at"`
	Message     string    `json:"message,omitempty"`
}
