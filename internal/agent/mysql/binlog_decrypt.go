// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package mysql

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha512"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

var binlogPlainMagic = []byte{0xfe, 'b', 'i', 'n'}

// decryptBinlog reads only the encryption header and the plaintext magic up
// front. The remainder is streamed; no plaintext binlog is written to disk.
// MySQL's v1 format is not authenticated. Checking its decrypted magic rejects
// wrong master keys, while mysqlbinlog verifies the events and their checksums.
func decryptBinlog(ctx context.Context, src io.Reader, runtime agent.EncryptionRuntime) (io.Reader, error) {
	var header [512]byte
	if _, err := io.ReadFull(src, header[:4]); err != nil {
		return nil, errors.New("binlog header truncated")
	}
	if bytes.Equal(header[:4], binlogPlainMagic) {
		return io.MultiReader(bytes.NewReader(binlogPlainMagic), src), nil
	}
	if !bytes.Equal(header[:4], []byte{0xfd, 'b', 'i', 'n'}) {
		return nil, errors.New("unsupported binlog magic")
	}
	if _, err := io.ReadFull(src, header[4:]); err != nil {
		return nil, errors.New("encrypted binlog header truncated")
	}
	if header[4] != 1 {
		return nil, errors.New("unsupported binlog encryption version")
	}
	var id []byte
	var password, iv []byte
	for p := 5; p < len(header) && header[p] != 0; {
		typ := header[p]
		p++
		switch typ {
		case 1:
			if id != nil || p >= len(header) {
				return nil, errors.New("invalid encrypted binlog key field")
			}
			n := int(header[p])
			p++
			if n == 0 || n > len(header)-p {
				return nil, errors.New("invalid encrypted binlog key field")
			}
			id = header[p : p+n]
			p += n
		case 2:
			if password != nil || len(header)-p < 32 {
				return nil, errors.New("invalid encrypted binlog password field")
			}
			password = header[p : p+32]
			p += 32
		case 3:
			if iv != nil || len(header)-p < aes.BlockSize {
				return nil, errors.New("invalid encrypted binlog IV field")
			}
			iv = header[p : p+aes.BlockSize]
			p += aes.BlockSize
		default:
			return nil, errors.New("unsupported encrypted binlog header field")
		}
	}
	if len(id) == 0 || password == nil || iv == nil {
		return nil, errors.New("incomplete encrypted binlog header")
	}
	if runtime == nil || !runtime.Ready() {
		return nil, errors.New("binlog encryption locked")
	}
	path := base64.StdEncoding.EncodeToString([]byte(strconv.Itoa(len(id)) + "_" + string(id) + "0_"))
	var data map[string]any
	var ok bool
	if contextual, supported := runtime.(agent.ContextEncryptionRuntime); supported {
		data, ok = contextual.EngineKeyContext(ctx, encryption.BrokerMount, path, 0)
	} else {
		data, ok = runtime.EngineKey(encryption.BrokerMount, path, 0)
	}
	if !ok {
		return nil, errors.New("binlog master key unavailable")
	}
	value, ok := data["value"].(string)
	if !ok || data["type"] != "AES" {
		return nil, errors.New("invalid binlog master key")
	}
	key, err := base64.StdEncoding.DecodeString(value)
	defer encryption.Zero(key)
	if err != nil || len(key) != 32 {
		return nil, errors.New("invalid binlog master key")
	}
	block, _ := aes.NewCipher(key)
	cipher.NewCBCDecrypter(block, iv).CryptBlocks(password, password)
	defer encryption.Zero(password)
	digest := sha512.Sum512(password)
	defer encryption.Zero(digest[:])
	block, _ = aes.NewCipher(digest[:32])
	var counter [aes.BlockSize]byte
	copy(counter[:8], digest[32:40])
	reader := &cipher.StreamReader{S: cipher.NewCTR(block, counter[:]), R: src}
	var magic [4]byte
	if _, err := io.ReadFull(reader, magic[:]); err != nil {
		return nil, errors.New("encrypted binlog payload truncated")
	}
	if !bytes.Equal(magic[:], binlogPlainMagic) {
		return nil, errors.New("binlog decryption failed")
	}
	return io.MultiReader(bytes.NewReader(binlogPlainMagic), reader), nil
}

// binlogInput keeps unencrypted invocations unchanged, including their direct
// file access. Encrypted members always pass decrypted bytes on stdin.
func binlogInput(ctx context.Context, cmd *exec.Cmd, name string, runtime agent.EncryptionRuntime) (func(), error) {
	if runtime == nil {
		cmd.Args = append(cmd.Args, name)
		return func() {}, nil
	}
	file, err := os.Open(name)
	if err != nil {
		return nil, errors.New("binlog open failed")
	}
	reader, err := decryptBinlog(ctx, file, runtime)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	cmd.Args = append(cmd.Args, "-")
	cmd.Stdin = reader
	return func() { _ = file.Close() }, nil
}

func replayBinlogFiles(ctx context.Context, runtime agent.EncryptionRuntime, s myspec.Spec, client string, logs replayLogs, backup, target string) error {
	if runtime == nil {
		a := exec.CommandContext(ctx, filepath.Join(s.ServerDir, "bin", "mysqlbinlog"), replayBinlogArguments(logs, backup, target)...)
		a.Env = nativeEnv()
		b := exec.CommandContext(ctx, filepath.Join(s.ServerDir, "bin", "mysql"), "--defaults-file="+client, "--binary-mode")
		b.Env = nativeEnv()
		return pipeline(a, b)
	}
	// Each stdin is a complete binlog with its own format-description event.
	// Separate sessions also preserve mysqlbinlog's per-file prologue/epilogue.
	// GTID filters apply to every file; start-position applies only to the first.
	for i, file := range logs.Files {
		args := []string{"--skip-gtids=false", "--exclude-gtids=" + backup, "--include-gtids=" + target}
		if i == 0 && logs.StartPosition != 0 {
			args = append(args, "--start-position="+strconv.FormatUint(logs.StartPosition, 10))
		}
		a := exec.CommandContext(ctx, filepath.Join(s.ServerDir, "bin", "mysqlbinlog"), args...)
		a.Env = nativeEnv()
		closeInput, err := binlogInput(ctx, a, file.Path, runtime)
		if err != nil {
			return err
		}
		b := exec.CommandContext(ctx, filepath.Join(s.ServerDir, "bin", "mysql"), "--defaults-file="+client, "--binary-mode")
		b.Env = nativeEnv()
		err = pipeline(a, b)
		closeInput()
		if err != nil {
			return err
		}
	}
	return nil
}
