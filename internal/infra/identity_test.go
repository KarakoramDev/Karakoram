// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package infra_test

import (
	"context"
	"errors"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/infra"
)

type hostnameIdentityBackend struct {
	infra.Backend
	service *infra.Service
	failure error
}

func (b hostnameIdentityBackend) GetService(context.Context, string) (*infra.Service, error) {
	return b.service, b.failure
}

func TestConfirmServiceAbsentPreservesHostnameSemantics(t *testing.T) {
	for _, tc := range []struct {
		name    string
		service *infra.Service
		failure error
		absent  bool
		want    error
	}{
		{name: "absent", absent: true},
		{name: "live", service: &infra.Service{Hostname: "member", ID: "recorded"}},
		{name: "reused", service: &infra.Service{Hostname: "member", ID: "other"}, want: infra.ErrConflict},
		{name: "wrong-name", service: &infra.Service{Hostname: "other", ID: "recorded"}, want: infra.ErrConflict},
		{name: "transient", failure: infra.ErrUnavailable, want: infra.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			absent, err := infra.ConfirmServiceAbsent(t.Context(), hostnameIdentityBackend{service: tc.service, failure: tc.failure}, "member", "recorded")
			if absent != tc.absent || !errors.Is(err, tc.want) {
				t.Fatalf("absence = %v, error = %v; want %v, %v", absent, err, tc.absent, tc.want)
			}
		})
	}
}
