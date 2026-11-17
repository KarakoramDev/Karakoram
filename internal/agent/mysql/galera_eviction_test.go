// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

func TestStoppedGaleraStatusReportsOnlyProvenEviction(t *testing.T) {
	for _, scenario := range []string{"evicted", "unfinished join", "foreign receipt", "missing receipt", "foreign state", "malformed state"} {
		t.Run(scenario, func(t *testing.T) {
			spec := testGaleraSpec()
			spec.Galera.Bootstrap = false
			root := t.TempDir()
			p := dataPaths(root)
			for _, dir := range []string{p.root, p.data} {
				if err := privateDir(dir); err != nil {
					t.Fatal(err)
				}
			}
			id := myspec.DataIdentity{Initialized: true, ServerUUID: "11111111-1111-1111-1111-111111111111", FormationEpoch: 1}
			if err := durableJSON(filepath.Join(p.root, "initialized.json"), id); err != nil {
				t.Fatal(err)
			}
			receipt := galeraIdentity{ClusterName: spec.Galera.ClusterName, Member: spec.Member, FormationEpoch: 1, StateUUID: "22222222-2222-2222-2222-222222222222"}
			if scenario == "foreign receipt" {
				receipt.Member = "other-member"
			}
			if scenario != "missing receipt" {
				if err := durableJSON(filepath.Join(p.root, "sst-authorized.json"), receipt); err != nil {
					t.Fatal(err)
				}
			}
			uuid := galeraTransferRequiredUUID
			if scenario == "foreign state" {
				uuid = "33333333-3333-3333-3333-333333333333"
			}
			if scenario == "malformed state" {
				uuid = "not-a-uuid"
			}
			if err := os.WriteFile(filepath.Join(p.data, "grastate.dat"), []byte("uuid: "+uuid+"\nseqno: -1\nsafe_to_bootstrap: 0\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if scenario == "unfinished join" {
				if err := os.WriteFile(filepath.Join(p.root, galeraUnsyncedMarker), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			runner := &Runner{current: spec, dir: root}
			status, err := runner.status(t.Context())
			_, guardErr := guardGaleraIdentity(spec, p)
			if scenario == "evicted" {
				if err != nil || !status.GaleraEvicted || status.MemberState != "Inconsistent" || status.Online(true) {
					t.Fatalf("eviction unavailable after native exit: %+v %v", status, err)
				}
				if !errors.Is(guardErr, errGaleraEvicted) {
					t.Fatalf("identity guard no longer refuses eviction: %v", guardErr)
				}
			} else if status.GaleraEvicted || err == nil {
				t.Fatalf("unproven eviction reported: %+v %v", status, err)
			}
			if scenario == "unfinished join" && guardErr != nil {
				t.Fatalf("unfinished join no longer retryable: %v", guardErr)
			}
			if _, err := os.Stat(filepath.Join(p.root, galeraUnsyncedMarker)); scenario != "unfinished join" && !os.IsNotExist(err) {
				t.Fatal("observation created launch authorization")
			}
		})
	}
}
