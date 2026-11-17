// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package myspec

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestGaleraEvictionStatusIsAdditive(t *testing.T) {
	var current StatusResponse
	if err := json.Unmarshal([]byte(`{"memberState":"OFFLINE","memberRole":"SECONDARY"}`), &current); err != nil || current.GaleraEvicted {
		t.Fatalf("legacy status gained eviction authority: %+v %v", current, err)
	}
	raw, err := json.Marshal(current)
	if err != nil || strings.Contains(string(raw), "galeraEvicted") {
		t.Fatalf("optional false field was emitted: %s %v", raw, err)
	}
	current.MemberState, current.MemberRole, current.GaleraEvicted = "Inconsistent", "", true
	raw, err = json.Marshal(current)
	if err != nil {
		t.Fatal(err)
	}
	// The deployed client uses ordinary JSON decoding, so old control planes
	// ignore the new field and still observe a non-startable/non-writer state.
	var legacy struct {
		MemberState string `json:"memberState"`
		MemberRole  string `json:"memberRole"`
	}
	if err := json.Unmarshal(raw, &legacy); err != nil || legacy.MemberState != "Inconsistent" || legacy.MemberRole != "" {
		t.Fatalf("new status unsafe for an old reader: %+v %v", legacy, err)
	}
}
