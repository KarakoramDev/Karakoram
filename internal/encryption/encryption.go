// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

// Package encryption holds the key hierarchy shared by the control plane, the
// member agent and engine runners for encryption at rest (ADR 0071): cluster
// root key (CRK) checks, HKDF derivations, engine-key record sealing and the
// member-local broker conventions. It contains no KMS or transport code.
package encryption

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

// Modes of spec.encryption.mode.
const (
	ModeAutomatic = "automatic"
	ModeManual    = "manual"
)

// Member-agent encryption states reported in agent status and projected into
// cluster status. They are public.
const (
	StateLocked         = "Locked"
	StateUnlocking      = "Unlocking"
	StateUnlocked       = "Unlocked"
	StateKMSUnreachable = "KMSUnreachable"
	StateKeyMismatch    = "KeyMismatch"
)

// Cluster condition types projected by providers.
const (
	ConditionLocked       = "Locked"
	ConditionKMSReachable = "KMSReachable"
	ConditionKeyRotation  = "EncryptionKeyRotation"
)

// Broker conventions. Engines are configured with these values; changing one
// is a rolling-compatibility change for existing members.
const (
	// BrokerAddress is the loopback listener of the agent key broker.
	BrokerAddress = "127.0.0.1:8215"
	// BrokerHost and BrokerPort are the parts engines need separately.
	BrokerHost = "127.0.0.1"
	BrokerPort = 8215
	// BrokerMount is the single KV v2 mount every engine uses.
	BrokerMount = "karakoram"
	// BrokerDir is relative to the member data directory (DATA_DIR).
	BrokerDir = "karakoram/kms"
	// BrokerCAFile and BrokerTokenFile are relative to BrokerDir. The CA is
	// public; the token is regenerated on every unlock and is useless without
	// a running, unlocked agent.
	BrokerCAFile    = "broker-ca.pem"
	BrokerTokenFile = "broker-token"
	// PSMDBSecretPath is the per-cluster PSMDB master-key path below the mount.
	PSMDBSecretPath = "psmdb/master"
)

// CRKSize is the cluster root key length in bytes.
const CRKSize = 32

// HKDF purposes. Each purpose yields an independent 32-byte key.
const (
	PurposeKV         = "karakoram/kv/v1"
	PurposePgBackRest = "karakoram/backup/pgbackrest/v1"
	PurposeXtraBackup = "karakoram/backup/xtrabackup/v1"
	PurposePBMSSEC    = "karakoram/backup/pbm-ssec/v1"
)

const kcvLabel = "karakoram key check v1"

// ErrRecord marks an engine-key record that fails authentication.
var ErrRecord = errors.New("encryption: engine-key record does not authenticate")

// NewCRK returns a fresh random cluster root key.
func NewCRK() ([]byte, error) {
	k := make([]byte, CRKSize)
	if _, err := io.ReadFull(rand.Reader, k); err != nil {
		return nil, fmt.Errorf("encryption: generate cluster root key: %w", err)
	}
	return k, nil
}

// KCV returns the public key check value of a CRK (16 hex characters).
func KCV(crk []byte) string {
	m := hmac.New(sha256.New, crk)
	m.Write([]byte(kcvLabel))
	return hex.EncodeToString(m.Sum(nil)[:8])
}

// CheckKCV reports whether crk matches a recorded KCV in constant time.
func CheckKCV(crk []byte, kcv string) bool {
	return hmac.Equal([]byte(KCV(crk)), []byte(kcv))
}

// WrapAAD binds a wrapped CRK to the cluster identity and keyring entry.
// clusterUID is the immutable cluster identity, entry the keyring entry ID.
func WrapAAD(clusterUID, entry string) []byte {
	return []byte("karakoram/crk/v1\x00" + clusterUID + "\x00" + entry)
}

// Derive returns a 32-byte key for purpose from crk, bound to clusterUID.
func Derive(crk []byte, clusterUID, purpose string) ([]byte, error) {
	if len(crk) != CRKSize {
		return nil, errors.New("encryption: invalid cluster root key length")
	}
	return hkdf.Key(sha256.New, crk, []byte(clusterUID), purpose, 32)
}

// RecordAAD is the associated data of one engine-key record version.
func RecordAAD(clusterUID, entry, mount, path string, version int) []byte {
	b := make([]byte, 0, 64+len(clusterUID)+len(entry)+len(mount)+len(path))
	b = append(b, "karakoram/kv-record/v1\x00"...)
	for _, s := range []string{clusterUID, entry, mount, path} {
		b = binary.BigEndian.AppendUint32(b, uint32(len(s)))
		b = append(b, s...)
	}
	return binary.BigEndian.AppendUint64(b, uint64(version))
}

// SealRecord encrypts one engine-key value with the KV key derived from the
// CRK of keyring entry `entry`. The result is nonce||ciphertext.
func SealRecord(kvKey, plaintext, aad []byte) ([]byte, error) {
	g, err := gcm(kvKey)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, g.NonceSize(), g.NonceSize()+len(plaintext)+g.Overhead())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("encryption: nonce: %w", err)
	}
	return g.Seal(nonce, nonce, plaintext, aad), nil
}

// OpenRecord reverses SealRecord.
func OpenRecord(kvKey, sealed, aad []byte) ([]byte, error) {
	g, err := gcm(kvKey)
	if err != nil {
		return nil, err
	}
	if len(sealed) < g.NonceSize()+g.Overhead() {
		return nil, ErrRecord
	}
	out, err := g.Open(nil, sealed[:g.NonceSize()], sealed[g.NonceSize():], aad)
	if err != nil {
		return nil, ErrRecord
	}
	return out, nil
}

func gcm(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, errors.New("encryption: invalid record key length")
	}
	b, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(b)
}

// Zero overwrites b. Go cannot guarantee no other copies exist; callers use it
// to shorten the lifetime of key material they own.
func Zero(b []byte) {
	for i := range b {
		b[i] = 0
	}
}
