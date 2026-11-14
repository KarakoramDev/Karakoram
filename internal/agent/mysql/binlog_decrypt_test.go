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
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
)

type binlogTestRuntime struct {
	key    []byte
	lookup func(string, string, int) (map[string]any, bool)
}

func (*binlogTestRuntime) Ready() bool         { return true }
func (*binlogTestRuntime) BrokerURL() string   { return "" }
func (*binlogTestRuntime) CAFile() string      { return "" }
func (*binlogTestRuntime) TokenFile() string   { return "" }
func (*binlogTestRuntime) Token() string       { return "" }
func (*binlogTestRuntime) ActiveEntry() string { return "" }
func (*binlogTestRuntime) BackupKey(string, string) ([]byte, error) {
	panic("unexpected backup key lookup")
}
func (r *binlogTestRuntime) EngineKey(mount, path string, version int) (map[string]any, bool) {
	if r.lookup != nil {
		return r.lookup(mount, path, version)
	}
	if mount != encryption.BrokerMount || path != base64.StdEncoding.EncodeToString([]byte("7_testkey0_")) || version != 0 {
		return nil, false
	}
	return map[string]any{"type": "AES", "value": base64.StdEncoding.EncodeToString(r.key)}, true
}

type contextBinlogTestRuntime struct {
	binlogTestRuntime
	lookupContext func(context.Context, string, string, int) (map[string]any, bool)
}

func (r *contextBinlogTestRuntime) EngineKeyContext(ctx context.Context, mount, path string, version int) (map[string]any, bool) {
	return r.lookupContext(ctx, mount, path, version)
}

func TestBinlogDecryptContextLookup(t *testing.T) {
	key := bytes.Repeat([]byte{0x27}, 32)
	plain := []byte("\xfebinarchived-payload")
	data := encryptedBinlogFixture(plain, key)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	called := false
	runtime := &contextBinlogTestRuntime{
		binlogTestRuntime: binlogTestRuntime{lookup: func(string, string, int) (map[string]any, bool) {
			t.Fatal("used cache-only lookup")
			return nil, false
		}},
		lookupContext: func(got context.Context, mount, path string, version int) (map[string]any, bool) {
			called = true
			if got != ctx || mount != encryption.BrokerMount || path != base64.StdEncoding.EncodeToString([]byte("7_testkey0_")) || version != 0 {
				t.Fatal("lookup lost request context or key identity")
			}
			if got.Err() != nil {
				return nil, false
			}
			return map[string]any{"type": "AES", "value": base64.StdEncoding.EncodeToString(key)}, true
		},
	}
	reader, err := decryptBinlog(ctx, bytes.NewReader(data), runtime)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(reader)
	if err != nil || !called || !bytes.Equal(got, plain) {
		t.Fatal("context-aware key lookup failed", err)
	}
	cancel()
	if _, err = decryptBinlog(ctx, bytes.NewReader(data), runtime); err == nil {
		t.Fatal("accepted canceled key lookup")
	}
}

func encryptedBinlogFixture(plain, key []byte) []byte {
	header := make([]byte, 512)
	copy(header, []byte{0xfd, 'b', 'i', 'n', 1, 1, 7})
	copy(header[7:], "testkey")
	header[14] = 2
	password := bytes.Repeat([]byte{0x42}, 32)
	iv := bytes.Repeat([]byte{0x13}, 16)
	block, _ := aes.NewCipher(key)
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(header[15:47], password)
	header[47] = 3
	copy(header[48:64], iv)
	digest := sha512.Sum512(password)
	block, _ = aes.NewCipher(digest[:32])
	counter := make([]byte, 16)
	copy(counter, digest[32:40])
	out := make([]byte, len(plain))
	cipher.NewCTR(block, counter).XORKeyStream(out, plain)
	return append(header, out...)
}

func TestBinlogDecrypt(t *testing.T) {
	key := bytes.Repeat([]byte{0x27}, 32)
	plain := append([]byte{0xfe, 'b', 'i', 'n'}, bytes.Repeat([]byte("large-stream\x00"), 1<<20)...)
	encrypted := encryptedBinlogFixture(plain, key)
	for _, tc := range []struct {
		name string
		data []byte
		key  []byte
		bad  bool
	}{
		{"encrypted", encrypted, key, false},
		{"plaintext", plain, nil, false},
		{"wrong-key", encrypted, bytes.Repeat([]byte{0x28}, 32), true},
		{"truncated-header", encrypted[:511], key, true},
		{"truncated-magic", plain[:3], key, true},
		{"truncated-payload", encrypted[:514], key, true},
		{"unknown-magic", []byte("nope"), key, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := bytes.NewReader(tc.data)
			reader, err := decryptBinlog(t.Context(), source, &binlogTestRuntime{key: tc.key})
			if tc.bad {
				if err == nil {
					t.Fatal("accepted invalid binlog")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if consumed := source.Size() - int64(source.Len()); consumed > 516 {
				t.Fatalf("decryptor buffered the payload: consumed %d bytes before the first read", consumed)
			}
			got, err := io.ReadAll(reader)
			if err != nil || !bytes.Equal(got, plain) {
				t.Fatal("decrypted content differs", err)
			}
		})
	}
	for _, tc := range []struct {
		name   string
		mutate func([]byte)
	}{
		{"unknown-version", func(b []byte) { b[4] = 2 }},
		{"unknown-field", func(b []byte) { b[5] = 9 }},
		{"missing-fields", func(b []byte) { b[5] = 0 }},
		{"duplicate-field", func(b []byte) { b[64] = 3 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.Clone(encrypted)
			tc.mutate(data)
			if _, err := decryptBinlog(t.Context(), bytes.NewReader(data), &binlogTestRuntime{key: key}); err == nil {
				t.Fatal("accepted invalid header")
			}
		})
	}
}

func TestBinlogDecryptRuntimeFailures(t *testing.T) {
	key := bytes.Repeat([]byte{1}, 32)
	data := encryptedBinlogFixture([]byte{0xfe, 'b', 'i', 'n'}, key)
	for _, runtime := range []*binlogTestRuntime{nil, {lookup: func(string, string, int) (map[string]any, bool) { return nil, false }}, {key: []byte{1}}} {
		// Keep a genuinely nil interface for the locked case.
		if runtime == nil {
			if _, err := decryptBinlog(t.Context(), bytes.NewReader(data), nil); err == nil {
				t.Fatal("accepted locked runtime")
			}
			continue
		}
		if _, err := decryptBinlog(t.Context(), bytes.NewReader(data), runtime); err == nil {
			t.Fatal("accepted missing or invalid key")
		}
	}
}

func TestDecodeBinlogDecryptStdin(t *testing.T) {
	key := bytes.Repeat([]byte{1}, 32)
	file := filepath.Join(t.TempDir(), "binlog.000001")
	if err := os.WriteFile(file, encryptedBinlogFixture([]byte("\xfebinpayload"), key), 0600); err != nil {
		t.Fatal(err)
	}
	s := fakeMysqlbinlog(t, "case \" $* \" in *' --start-position=486 - '*) ;; *) exit 8;; esac\n[ \"$(cat)\" = \"$(printf '\\376binpayload')\" ] || exit 9\nprintf '%s' "+shellQuote(streamTransaction())+"\n")
	out, err := decodeBinlogFrom(t.Context(), s, file, 486, nil, &binlogTestRuntime{key: key})
	if err != nil || out.DecodePosition != 486 {
		t.Fatalf("decode failed: %v", err)
	}
	raw, _ := os.ReadFile(file)
	if !bytes.Equal(raw[:4], []byte{0xfd, 'b', 'i', 'n'}) {
		t.Fatal("archive modified")
	}
}

func TestReplayBinlogDecryptPerFile(t *testing.T) {
	key := bytes.Repeat([]byte{1}, 32)
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	s := fakeMysqlbinlog(t, "printf '%s\\n' \"$*\" >> "+shellQuote(calls)+"\ncat\n")
	if err := os.WriteFile(filepath.Join(s.ServerDir, "bin", "mysql"), []byte("#!/bin/sh\ncase \" $* \" in *' --binary-mode '*) ;; *) exit 8;; esac\ncat >/dev/null\n"), 0700); err != nil {
		t.Fatal(err)
	}
	logs := replayLogs{StartPosition: 486}
	for i := range 2 {
		name := filepath.Join(dir, string(rune('a'+i)))
		if err := os.WriteFile(name, encryptedBinlogFixture([]byte("\xfebinpayload"), key), 0600); err != nil {
			t.Fatal(err)
		}
		logs.Files = append(logs.Files, replayFile{Path: name})
	}
	if err := replayBinlogFiles(t.Context(), &binlogTestRuntime{key: key}, s, "client.cnf", logs, "backup", "target"); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(calls)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(got)), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "--start-position=486") || strings.Contains(lines[1], "--start-position") {
		t.Fatalf("incorrect file boundaries: %s", got)
	}
	for _, line := range lines {
		if !strings.Contains(line, "--exclude-gtids=backup --include-gtids=target") || !strings.HasSuffix(line, " -") {
			t.Fatalf("incorrect filters: %s", line)
		}
	}
}

func TestBinlogDecryptFetchesUncachedTombstonedKey(t *testing.T) {
	key := bytes.Repeat([]byte{0x27}, 32)
	plain := []byte("\xfebinretained-archive")
	path := base64.StdEncoding.EncodeToString([]byte("7_testkey0_"))
	now := time.Now()
	record, err := json.Marshal(map[string]string{"type": "AES", "value": base64.StdEncoding.EncodeToString(key)})
	if err != nil {
		t.Fatal(err)
	}
	store := &backupNativeStore{values: map[string][]keybroker.Version{
		encryption.BrokerMount + "/" + path: {{Version: 1, Data: record, CreatedAt: now, DeletedAt: &now}},
	}}
	broker := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: "ephemeral-test"}, store, nil)
	defer broker.Close()
	if _, ok := broker.Lookup(path, 0); ok {
		t.Fatal("test key unexpectedly cached")
	}
	runtime := &contextBinlogTestRuntime{
		lookupContext: func(ctx context.Context, mount, path string, version int) (map[string]any, bool) {
			if mount != encryption.BrokerMount {
				t.Fatal("wrong key mount")
			}
			return broker.LookupContext(ctx, path, version)
		},
	}
	reader, err := decryptBinlog(t.Context(), bytes.NewReader(encryptedBinlogFixture(plain, key)), runtime)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatal("uncached tombstoned master key did not decrypt archive", err)
	}
	if !bytes.Equal(store.values[encryption.BrokerMount+"/"+path][0].Data, record) {
		t.Fatal("broker modified durable plaintext fixture")
	}
}
