// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package agentapi

import (
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
)

var managedEngineKeys = [...]string{"net.port", "net.bindIp", "net.bindIpAll", "net.ipv6", "net.tls", "security.keyFile", "security.clusterAuthMode", "security.authorization", "security.transitionToAuth", "storage.dbPath", "storage.wiredTiger.engineConfig.cacheSizeGB", "replication.replSetName", "sharding.clusterRole", "sharding.configDB", "operationProfiling.slowOpThresholdMs", "processManagement", "systemLog.destination", "systemLog.path"}

// nativeEncryptionEngineKeys are mongod's native encryption settings. Providers
// refuse them on new clusters and on edits that add, change or remove them;
// clusters created before v0.5.0 that already set them keep them unchanged, so
// the agent still renders them.
var nativeEncryptionEngineKeys = [...]string{"security.enableEncryption", "security.encryptionCipherMode", "security.vault"}

// NativeEncryptionEngineConfig returns the native encryption settings in parsed
// overrides as dotted path to leaf value, so nested and dotted spellings of the
// same setting compare equal. Empty mappings count as values. A setting spelled
// more than once, or together with a parent or child setting, is ambiguous and
// returned as an error.
func NativeEncryptionEngineConfig(overrides map[string]any) (map[string]any, error) {
	found := map[string]any{}
	var duplicate error
	var walk func(map[string]any, string)
	walk = func(values map[string]any, prefix string) {
		for key, value := range values {
			path := prefix + key
			if nested, mapping := value.(map[string]any); mapping && len(nested) > 0 {
				walk(nested, path+".")
				continue
			}
			for _, native := range nativeEncryptionEngineKeys {
				if path != native && !strings.HasPrefix(path, native+".") {
					continue
				}
				for other := range found {
					if duplicate == nil && (other == path || strings.HasPrefix(other, path+".") || strings.HasPrefix(path, other+".")) {
						duplicate = fmt.Errorf("engineConfig sets %s more than once", path)
					}
				}
				found[path] = value
			}
		}
	}
	walk(overrides, "")
	if duplicate != nil {
		return nil, duplicate
	}
	return found, nil
}

// ParseEngineConfig is the shared provider/agent override policy. Parent scalar
// replacements and dotted YAML keys cannot bypass managed-key ownership.
func ParseEngineConfig(text string) (map[string]any, error) {
	var overrides map[string]any
	if err := yaml.Unmarshal([]byte(text), &overrides); err != nil {
		return nil, fmt.Errorf("engineConfig must be a YAML mapping: %w", err)
	}
	var validate func(map[string]any, string) error
	validate = func(values map[string]any, prefix string) error {
		for key, value := range values {
			path := prefix + key
			nested, mapping := value.(map[string]any)
			for _, owned := range managedEngineKeys {
				if path == owned || strings.HasPrefix(path, owned+".") || !mapping && strings.HasPrefix(owned, path+".") {
					return fmt.Errorf("engineConfig cannot override managed key %s", path)
				}
			}
			if mapping {
				if err := validate(nested, path+"."); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := validate(overrides, ""); err != nil {
		return nil, err
	}
	return overrides, nil
}
