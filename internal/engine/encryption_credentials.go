// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package engine

import (
	"sync"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/encryption"
)

// Rotation credentials are process-local and single-attempt. Losing this map on
// restart deliberately requires another human-authorized operation.
var rotationCredentials = struct {
	sync.Mutex
	values map[string][]byte
}{values: make(map[string][]byte)}

// PutEncryptionRotationCredential retains a copy only until it is consumed or
// the bounded queue-admission lifetime expires. It must precede enqueue/trigger.
func PutEncryptionRotationCredential(id string, credential []byte) {
	rotationCredentials.Lock()
	encryption.Zero(rotationCredentials.values[id])
	stored := append([]byte(nil), credential...)
	rotationCredentials.values[id] = stored
	rotationCredentials.Unlock()
	time.AfterFunc(time.Hour, func() {
		rotationCredentials.Lock()
		defer rotationCredentials.Unlock()
		current := rotationCredentials.values[id]
		if len(current) > 0 && len(stored) > 0 && &current[0] == &stored[0] {
			encryption.Zero(current)
			delete(rotationCredentials.values, id)
		}
	})
}

// TakeEncryptionRotationCredential transfers ownership to one attempt; the
// caller must zero the returned bytes, including on failure.
func TakeEncryptionRotationCredential(id string) []byte {
	rotationCredentials.Lock()
	defer rotationCredentials.Unlock()
	credential := rotationCredentials.values[id]
	delete(rotationCredentials.values, id)
	return credential
}

// HasEncryptionRotationCredential checks only whether an attempt is still
// authorized in this process, without exposing or consuming the credential.
func HasEncryptionRotationCredential(id string) bool {
	rotationCredentials.Lock()
	defer rotationCredentials.Unlock()
	return len(rotationCredentials.values[id]) > 0
}
