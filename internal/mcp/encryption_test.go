// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package mcp

import (
	"context"
	"net/http"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/api"
)

func TestEncryptionHumanOnlyOperations(t *testing.T) {
	blocked := []string{"unlockCluster", "rotateClusterEncryption", "createKMSProvider", "updateKMSProvider", "deleteKMSProvider", "verifyKMSProvider"}
	for _, id := range blocked {
		rule, ok := api.OperationAgent[id]
		if !ok || rule.Exposed || rule.Reason == "" {
			t.Errorf("%s must explicitly require a human: %+v", id, rule)
		}
	}
	operations, err := inventory()
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range operations {
		for _, id := range blocked {
			if op.ID == id {
				t.Errorf("human-only operation %s in MCP inventory", id)
			}
		}
	}
	for _, mode := range []string{"readonly", "readwrite"} {
		t.Run(mode, func(t *testing.T) {
			server, _ := testEndpoint(t, mode, "admin", http.NotFoundHandler(), nil, false)
			session := connectClient(t, server, "2026-07-28", nil)
			list, err := session.ListTools(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			names := map[string]bool{}
			for _, tool := range list.Tools {
				names[tool.Name] = true
			}
			for _, name := range []string{"kms_provider_list", "kms_provider_get"} {
				if !names[name] {
					t.Errorf("missing safe KMS tool %s", name)
				}
			}
		})
	}
}
