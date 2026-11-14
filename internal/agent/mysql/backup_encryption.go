// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"encoding/base64"
	"errors"
	"os"
	"os/exec"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
)

// attachBackupKey supplies XtraBackup's 32-byte AES256 string key through a
// private inherited pipe, never an argument, environment variable or disk file.
// The stable encoding is base64 of the first 24 HKDF-derived bytes (32 ASCII
// bytes, no padding). Backup and restore must use this same encoding forever.
func attachBackupKey(cmd *exec.Cmd, runtime agent.EncryptionRuntime, entry string) (func(), error) {
	if entry == "" {
		return func() {}, nil
	}
	if runtime == nil || !runtime.Ready() {
		return nil, errors.New("encryption_locked")
	}
	derived, err := runtime.BackupKey(entry, encryption.PurposeXtraBackup)
	defer encryption.Zero(derived)
	if err != nil {
		return nil, errors.New("backup_key_unavailable")
	}
	if len(derived) != 32 || len(cmd.ExtraFiles) != 0 {
		return nil, errors.New("backup_key_invalid")
	}
	var key [32]byte
	base64.StdEncoding.Encode(key[:], derived[:24])
	defer encryption.Zero(key[:])
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, errors.New("backup_key_pipe")
	}
	// One bounded 32-byte write fits in the empty pipe before process start.
	_, err = writer.Write(key[:])
	closeErr := writer.Close()
	if err != nil || closeErr != nil {
		reader.Close()
		return nil, errors.New("backup_key_pipe")
	}
	cmd.ExtraFiles = []*os.File{reader}
	cmd.Args = append(cmd.Args, "--encrypt-key-file=/dev/fd/3")
	return func() { _ = reader.Close() }, nil
}

func (e *Runner) encryptionRuntime() agent.EncryptionRuntime {
	e.mu.RLock()
	n := e.node
	e.mu.RUnlock()
	if n == nil {
		return nil
	}
	return n.Encryption()
}
