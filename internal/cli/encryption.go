// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/KarakoramDev/Karakoram/pkg/client"
	"github.com/spf13/cobra"
	"golang.org/x/term"
	"gopkg.in/yaml.v3"
)

const encryptionDataLoss = "Losing the KMS key or access to the KMS makes all data of this cluster, including every backup, permanently unrecoverable."

func encryptionFlags(c *cobra.Command, op string) {
	if op == "createCluster" || op == "createRestore" {
		c.Flags().String("encryption-mode", "", "Encryption mode: automatic or manual (new clusters only)")
		c.Flags().String("kms", "", "KMS provider in the cluster namespace")
		c.Flags().Bool("acknowledge-data-loss", false, encryptionDataLoss)
		c.Flags().String("kms-credential-file", "", "One-time manual-mode KMS credential file ('-' for stdin); otherwise hidden terminal prompt")
		_ = c.RegisterFlagCompletionFunc("encryption-mode", cobra.FixedCompletions([]string{"automatic", "manual"}, cobra.ShellCompDirectiveNoFileComp))
	}
	if strings.Contains(op, "KMSProvider") && (op == "createKMSProvider" || op == "updateKMSProvider") {
		c.Flags().String("type", "vault", "KMS plugin type: vault (Vault or OpenBao Transit)")
		c.Flags().String("config-file", "", "Public plugin configuration JSON/YAML object file ('-' for stdin)")
		c.Flags().String("description", "", "Provider description")
		for _, flag := range []string{"address", "transit-mount", "key-name", "vault-namespace", "ca-pem", "tls-server-name", "auth", "approle-mount", "role-id"} {
			c.Flags().String(flag, "", "Vault public configuration: "+flag)
		}
		_ = c.RegisterFlagCompletionFunc("type", cobra.FixedCompletions([]string{"vault"}, cobra.ShellCompDirectiveNoFileComp))
	}
	if op == "createKMSProvider" || op == "updateKMSProvider" || op == "verifyKMSProvider" || op == "unlockCluster" || op == "rotateClusterEncryption" {
		c.Flags().String("credential-file", "", "KMS credential file ('-' for stdin); hidden terminal prompt when required")
	}
	if op == "unlockCluster" {
		c.Flags().String("ttl", "", "Delegation lifetime as duration or seconds (60–3600 seconds; default 600)")
	}
}

// Credentials deliberately have no value flag and never fall back to echoed input.
func (a *app) kmsCredential(cmd *cobra.Command, flag string, required bool) (string, error) {
	path, _ := cmd.Flags().GetString(flag)
	var data []byte
	var err error
	if path == "-" {
		data, err = io.ReadAll(a.opts.In)
	} else if path != "" {
		data, err = os.ReadFile(path)
	} else if required || a.terminal() {
		if !a.terminal() {
			return "", usageError("--%s is required without a terminal", flag)
		}
		f, ok := a.opts.In.(*os.File)
		if !ok || !term.IsTerminal(int(f.Fd())) {
			return "", usageError("KMS credential requires a no-echo terminal or --%s", flag)
		}
		value, err := password(a.opts.In, a.opts.Err)
		if err != nil {
			return "", fmt.Errorf("cannot read KMS credential")
		}
		if value == "" {
			return "", usageError("KMS credential cannot be empty")
		}
		return value, nil
	} else {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("cannot read KMS credential")
	}
	value := strings.TrimRight(string(data), "\r\n")
	if value == "" {
		return "", usageError("KMS credential cannot be empty")
	}
	return value, nil
}

func (a *app) encryptionBody(cmd *cobra.Command, op string, args []string) (any, error) {
	body := map[string]any{}
	if op == "createKMSProvider" || op == "updateKMSProvider" {
		typ, _ := cmd.Flags().GetString("type")
		if typ != "vault" {
			return nil, usageError("--type must be vault")
		}
		config := map[string]any{}
		path, _ := cmd.Flags().GetString("config-file")
		fields := map[string]string{"address": "address", "transit-mount": "transitMount", "key-name": "keyName", "vault-namespace": "namespace", "ca-pem": "caPEM", "tls-server-name": "tlsServerName", "auth": "auth", "approle-mount": "approleMount", "role-id": "roleId"}
		if path != "" {
			for flag := range fields {
				if cmd.Flags().Changed(flag) {
					return nil, usageError("--config-file cannot be combined with --%s", flag)
				}
			}
			var data []byte
			var err error
			if path == "-" {
				data, err = io.ReadAll(a.opts.In)
			} else {
				data, err = os.ReadFile(path)
			}
			if err != nil {
				return nil, fmt.Errorf("cannot read KMS configuration")
			}
			if yaml.Unmarshal(data, &config) != nil || config == nil {
				return nil, usageError("--config-file must contain a JSON/YAML object")
			}
			if credential, _ := cmd.Flags().GetString("credential-file"); path == "-" && credential == "-" {
				return nil, usageError("configuration and credential cannot both read stdin")
			}
		} else {
			for flag, key := range fields {
				if v, _ := cmd.Flags().GetString(flag); v != "" {
					config[key] = v
				}
			}
			if config["auth"] == nil {
				config["auth"] = "token"
			}
		}
		// Reject secret-shaped configuration rather than accidentally persisting it as public data.
		for key := range config {
			lower := strings.ToLower(key)
			if strings.Contains(lower, "token") || strings.Contains(lower, "secret") || strings.Contains(lower, "credential") {
				return nil, usageError("KMS credentials must use --credential-file, not public configuration")
			}
		}
		body["config"] = config
		if op == "createKMSProvider" {
			body["name"] = args[0]
			body["type"] = typ
		}
		if cmd.Flags().Changed("description") {
			body["description"], _ = cmd.Flags().GetString("description")
		}
	}
	required := op == "unlockCluster"
	if op == "rotateClusterEncryption" {
		cluster, err := a.request(cmd.Context(), "getCluster", args, nil, nil)
		if err != nil {
			return nil, err
		}
		required = nested(cluster, "spec", "encryption", "mode") == "manual"
		if !required {
			if cmd.Flags().Changed("credential-file") {
				return nil, usageError("--credential-file is only needed for manual-mode rotation")
			}
			return body, nil
		}
	}
	credential, err := a.kmsCredential(cmd, "credential-file", required)
	if err != nil {
		return nil, err
	}
	if credential != "" {
		body["credential"] = credential
	}
	if op == "unlockCluster" {
		ttl, _ := cmd.Flags().GetString("ttl")
		if ttl != "" {
			seconds, err := strconv.Atoi(ttl)
			if err != nil {
				duration, e := time.ParseDuration(ttl)
				if e != nil || duration%time.Second != 0 {
					return nil, usageError("--ttl must be a whole number of seconds or duration")
				}
				seconds = int(duration / time.Second)
			}
			if seconds < 60 || seconds > 3600 {
				return nil, usageError("--ttl must be between 60 and 3600 seconds")
			}
			body["ttlSeconds"] = seconds
		}
	}
	return body, nil
}

func (a *app) applyEncryption(cmd *cobra.Command, body any) error {
	spec, _ := nested(body, "spec").(map[string]any)
	mode, _ := cmd.Flags().GetString("encryption-mode")
	kms, _ := cmd.Flags().GetString("kms")
	ack, _ := cmd.Flags().GetBool("acknowledge-data-loss")
	if mode == "" {
		if kms != "" || ack {
			return usageError("--encryption-mode is required")
		}
		if nested(body, "spec", "encryption") == nil && cmd.Flags().Changed("kms-credential-file") {
			return usageError("--encryption-mode is required")
		}
		if enc := nested(body, "spec", "encryption"); enc != nil {
			if nested(enc, "mode") != "automatic" && nested(enc, "mode") != "manual" {
				return usageError("spec.encryption.mode must be automatic or manual")
			}
			if value, _ := nested(enc, "kms").(string); value == "" {
				return usageError("spec.encryption.kms is required")
			}
			if nested(enc, "acknowledgeDataLoss") != true {
				return usageError("%s Set spec.encryption.acknowledgeDataLoss: true.", encryptionDataLoss)
			}
			if nested(enc, "credential") != nil {
				return usageError("KMS credentials must use --kms-credential-file, not the request body")
			}
			if nested(enc, "mode") == "automatic" && cmd.Flags().Changed("kms-credential-file") {
				return usageError("--kms-credential-file requires manual mode")
			}
			if nested(enc, "mode") == "manual" {
				value, err := a.kmsCredential(cmd, "kms-credential-file", true)
				if err != nil {
					return err
				}
				enc.(map[string]any)["credential"] = value
			}
		}
		return nil
	}
	if mode != "automatic" && mode != "manual" {
		return usageError("--encryption-mode must be automatic or manual")
	}
	if !ack {
		return usageError("%s Pass --acknowledge-data-loss to continue.", encryptionDataLoss)
	}
	if kms == "" {
		return usageError("--kms is required with --encryption-mode")
	}
	enc := map[string]any{"mode": mode, "kms": kms, "acknowledgeDataLoss": true}
	if mode == "manual" {
		value, err := a.kmsCredential(cmd, "kms-credential-file", true)
		if err != nil {
			return err
		}
		enc["credential"] = value
	} else if cmd.Flags().Changed("kms-credential-file") {
		return usageError("--kms-credential-file requires manual mode")
	}
	spec["encryption"] = enc
	return nil
}

func (a *app) encryptionWarning(result any) {
	enc := nested(result, "status", "encryption")
	if enc == nil {
		enc = nested(result, "encryption")
	}
	if enc == nil && nested(result, "spec", "encryption") == nil {
		return
	}
	fmt.Fprintf(a.opts.Err, "WARNING: %s\n", encryptionDataLoss)
	if enc != nil {
		fmt.Fprintf(a.opts.Err, "Encryption: %s\n", cell(enc))
	}
	conditions := nested(result, "status", "conditions")
	if conditions == nil {
		conditions = nested(result, "conditions")
	}
	if items, ok := conditions.([]any); ok {
		for _, condition := range items {
			if nested(condition, "type") == "EncryptionKeyReachableFromPlatform" && nested(condition, "status") == "True" {
				fmt.Fprintf(a.opts.Err, "WARNING: %s\n", cell(nested(condition, "message")))
			}
		}
	}
}

func dispatchEncryption(ctx context.Context, c *client.Client, op string, args []string, query, body []byte) (*http.Response, error) {
	switch op {
	case "listKMSProviders":
		var p client.ListKMSProvidersParams
		if err := json.Unmarshal(query, &p); err != nil {
			return nil, err
		}
		return c.ListKMSProviders(ctx, &p)
	case "getKMSProvider":
		var p client.GetKMSProviderParams
		if err := json.Unmarshal(query, &p); err != nil {
			return nil, err
		}
		return c.GetKMSProvider(ctx, args[0], &p)
	case "createKMSProvider":
		var p client.CreateKMSProviderParams
		if err := json.Unmarshal(query, &p); err != nil {
			return nil, err
		}
		return c.CreateKMSProviderWithBody(ctx, &p, "application/json", bytes.NewReader(body))
	case "updateKMSProvider":
		var p client.UpdateKMSProviderParams
		if err := json.Unmarshal(query, &p); err != nil {
			return nil, err
		}
		return c.UpdateKMSProviderWithBody(ctx, args[0], &p, "application/json", bytes.NewReader(body))
	case "deleteKMSProvider":
		var p client.DeleteKMSProviderParams
		if err := json.Unmarshal(query, &p); err != nil {
			return nil, err
		}
		return c.DeleteKMSProvider(ctx, args[0], &p)
	case "verifyKMSProvider":
		var p client.VerifyKMSProviderParams
		if err := json.Unmarshal(query, &p); err != nil {
			return nil, err
		}
		return c.VerifyKMSProviderWithBody(ctx, args[0], &p, "application/json", bytes.NewReader(body))
	case "unlockCluster":
		var p client.UnlockClusterParams
		if err := json.Unmarshal(query, &p); err != nil {
			return nil, err
		}
		return c.UnlockClusterWithBody(ctx, args[0], &p, "application/json", bytes.NewReader(body))
	default:
		var p client.RotateClusterEncryptionParams
		if err := json.Unmarshal(query, &p); err != nil {
			return nil, err
		}
		return c.RotateClusterEncryptionWithBody(ctx, args[0], &p, "application/json", bytes.NewReader(body))
	}
}
