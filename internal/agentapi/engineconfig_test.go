// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package agentapi

import (
	"reflect"
	"testing"
)

func TestNativeEncryptionEngineConfig(t *testing.T) {
	for config, want := range map[string]map[string]any{
		"security:\n  enableEncryption: true":                                                    {"security.enableEncryption": true},
		"security.enableEncryption: true":                                                        {"security.enableEncryption": true},
		"security:\n  encryptionCipherMode: AES256-CBC":                                          {"security.encryptionCipherMode": "AES256-CBC"},
		"security.encryptionCipherMode: AES256-CBC":                                              {"security.encryptionCipherMode": "AES256-CBC"},
		"security:\n  vault:\n    serverName: example.com\n    tokenFile: /tmp/vault-credential": {"security.vault.serverName": "example.com", "security.vault.tokenFile": "/tmp/vault-credential"},
		"security.vault:\n  serverName: example.com\n  tokenFile: /tmp/vault-credential":         {"security.vault.serverName": "example.com", "security.vault.tokenFile": "/tmp/vault-credential"},
		"security.vault.tokenFile: /tmp/vault-credential":                                        {"security.vault.tokenFile": "/tmp/vault-credential"},
		"security.vault: {}":   {"security.vault": map[string]any{}},
		"security.vault: null": {"security.vault": nil},
		"security:\n  javascriptEnabled: false\n  enableEncryption: false": {"security.enableEncryption": false},
		"security:\n  javascriptEnabled: false":                            {},
		"security: {}":                                                     {},
		"":                                                                 {},
	} {
		// The agent renders grandfathered settings; providers decide admission.
		overrides, err := ParseEngineConfig(config)
		if err != nil {
			t.Fatalf("%q refused: %v", config, err)
		}
		if got, err := NativeEncryptionEngineConfig(overrides); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%q: got %#v (%v), want %#v", config, got, err, want)
		}
	}
	for _, config := range []string{
		"security:\n  enableEncryption: true\nsecurity.enableEncryption: false",
		"security.vault.serverName: a\nsecurity:\n  vault:\n    serverName: b",
		"security.vault: {}\nsecurity:\n  vault:\n    serverName: b",
		"security.vault: null\nsecurity.vault.tokenFile: /tmp/t",
	} {
		overrides, err := ParseEngineConfig(config)
		if err != nil {
			t.Fatalf("%q refused: %v", config, err)
		}
		// Repeated spellings are ambiguous, whatever the map iteration order.
		for range 20 {
			if _, err := NativeEncryptionEngineConfig(overrides); err == nil {
				t.Fatalf("%q: ambiguous native encryption settings accepted", config)
			}
		}
	}
	if _, err := ParseEngineConfig("security: disabled"); err == nil {
		t.Fatal("parent scalar replacement of managed security keys accepted")
	}
}
