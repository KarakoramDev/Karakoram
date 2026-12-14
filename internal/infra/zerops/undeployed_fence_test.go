// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package zerops

import (
	"errors"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/infra"
)

// A runtime re-imported by runtime recovery stays READY_TO_DEPLOY, and the
// platform refuses to stop it. That refusal is definitive and leaves no
// lifecycle receipt, so the exact-identity delete that engines use to fence
// such a runtime is admitted and completes.
func TestUndeployedRuntimeStopRejectedThenDeletedByID(t *testing.T) {
	server, fake := newFakeAPIWithState(t)
	fake.rejectUndeployedStop = true
	b := hardeningBackend(t, server, nil)
	id := importHardeningRuntime(t, b)
	service, err := b.GetService(t.Context(), "member")
	if err != nil || service == nil || service.ID != id || service.Status != infra.StatusReadyToDeploy {
		t.Fatalf("imported runtime: %+v %v", service, err)
	}
	if _, err := b.Stop(t.Context(), "member"); !errors.Is(err, infra.ErrRejected) || !strings.Contains(err.Error(), "serviceStackIsReadyToDeploy") {
		t.Fatalf("stop of a never-deployed runtime: %v", err)
	}
	receipt, err := b.receipt(t.Context(), id)
	if err != nil || receipt.Action != "" {
		t.Fatalf("rejected stop left a lifecycle receipt: %+v %v", receipt, err)
	}
	op, err := b.DeleteServiceByID(t.Context(), "member", id)
	if err != nil {
		t.Fatal(err)
	}
	if st, err := b.OpStatus(t.Context(), op); err != nil || !st.Done || st.Failed {
		t.Fatalf("delete status: %+v %v", st, err)
	}
	absent, err := infra.ConfirmServiceAbsent(t.Context(), b, "member", id)
	if err != nil || !absent {
		t.Fatalf("deleted runtime not confirmed absent: %v %v", absent, err)
	}
}
