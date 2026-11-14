// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package rbac

import "testing"

func TestEncryptionPermissions(t *testing.T) {
	e, _ := fixture(t)
	for _, action := range []string{"read", "create", "update", "delete"} {
		if !KnownPermission("kms-providers", action) {
			t.Errorf("missing KMS provider vocabulary: %s", action)
		}
		for _, role := range []string{"role:admin", "role:operator", "role:viewer"} {
			want := role == "role:admin" || action == "read"
			if got := e.Can([]string{role}, "kms-providers", action, "prod/keys"); got != want {
				t.Errorf("%s kms-providers:%s = %v, want %v", role, action, got, want)
			}
		}
	}
	if !KnownPermission("clusters", "unlock") {
		t.Fatal("missing clusters:unlock vocabulary")
	}
	for _, role := range []string{"role:admin", "role:operator", "role:viewer"} {
		if got := e.Can([]string{role}, "clusters", "unlock", "prod/orders"); got != (role != "role:viewer") {
			t.Errorf("%s clusters:unlock = %v", role, got)
		}
	}
	if got := ResourceObjectParam("kms-providers"); got != "kms" {
		t.Errorf("KMS provider object parameter = %q", got)
	}
	if _, err := parse("p, user:alice, kms-providers, read, prod/keys, allow\np, user:alice, clusters, unlock, prod/orders, allow"); err != nil {
		t.Fatal(err)
	}
}
