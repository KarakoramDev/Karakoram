// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
	"github.com/KarakoramDev/Karakoram/internal/reconciler"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

func TestEncryptedBootstrapOperationFailureAndRecovery(t *testing.T) {
	for _, tc := range []struct {
		topology string
		terminal bool
	}{
		{"single", false}, {"single", true}, {"ha", false}, {"ha", true},
	} {
		terminal := tc.terminal
		name := "transient"
		if terminal {
			name = "deterministic"
		}
		t.Run(tc.topology+"/"+name, func(t *testing.T) {
			p, rc, b := setup(t, tc.topology)
			s := converge(t, p, rc)
			m := s.data()[0]
			m.Stage = "deployed"
			s.Formed = false
			if err := save(rc.Cluster, s); err != nil {
				t.Fatal(err)
			}
			st := rc.Store.(*store.Store)
			if err := st.UpdateClusterSpec(t.Context(), rc.Cluster.Ref(), rc.Cluster.Spec); err != nil {
				t.Fatal(err)
			}
			current, err := st.GetCluster(t.Context(), rc.Cluster.Ref())
			if err != nil {
				t.Fatal(err)
			}
			rc.Cluster.Generation = current.Generation
			rc.Cluster.Status.ObservedGeneration = 0
			if err = st.UpdateClusterState(t.Context(), rc.Cluster); err != nil {
				t.Fatal(err)
			}
			message := "encrypted PostgreSQL bootstrap failed at principal-key-setup; category=native-bootstrap-error; origin=local-bootstrap; SQLSTATE XX000; severity=ERROR"
			if terminal {
				message = "encrypted PostgreSQL bootstrap failed at principal-key-setup; category=required-pg_tde-api-unavailable; origin=local-ParseFuncOrColumn; SQLSTATE 42883; severity=ERROR"
			}
			b.statusOverrides = map[string]pgspec.StatusResponse{m.Name: {BootstrapError: message, BootstrapFailed: terminal}}
			// The first encrypted bootstrap failed before any configuration
			// could be acknowledged. Native evidence must outrank that zero
			// acknowledgement in both member and operation diagnostics.
			b.genericOverrides = map[string]agentapi.Status{m.Name: {ConfigVersion: 0, Error: "encrypted PostgreSQL bootstrap failed"}}
			status, err := p.Status(t.Context(), rc)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, condition := range status.Conditions {
				if condition.Type == "Bootstrap/"+m.Name && strings.Contains(condition.Message, message) {
					found = true
				}
			}
			if !found {
				t.Fatalf("member bootstrap condition omitted native error: %+v", status.Conditions)
			}
			op := &domain.Operation{ID: "encrypted-create", Cluster: rc.Cluster.Name, Kind: domain.OperationCreate, TargetGeneration: rc.Cluster.Generation}
			if err = st.EnqueueOperation(t.Context(), op); err != nil {
				t.Fatal(err)
			}
			registry, err := engine.NewRegistry(p)
			if err != nil {
				t.Fatal(err)
			}
			observe := func(want domain.Phase, fragment string) {
				t.Helper()
				manager, err := reconciler.New(reconciler.Options{Store: st, Registry: registry, Context: *rc, ResyncInterval: 10 * time.Millisecond})
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				done := make(chan error, 1)
				go func() { done <- manager.Run(ctx) }()
				defer func() {
					cancel()
					if err := <-done; err != nil {
						t.Error(err)
					}
				}()
				for {
					got, err := st.GetOperation(t.Context(), op.ID)
					if err != nil {
						t.Fatal(err)
					}
					if got.Phase == want && strings.Contains(got.Message, fragment) {
						return
					}
					if got.Terminal() {
						t.Fatalf("unexpected terminal operation: %+v", got)
					}
					select {
					case <-ctx.Done():
						t.Fatalf("operation stayed %s: %s", got.Phase, got.Message)
					case <-time.After(5 * time.Millisecond):
					}
				}
			}
			if terminal {
				observe(domain.PhaseFailed, "required-pg_tde-api-unavailable")
			} else {
				observe(domain.PhaseRunning, "native-bootstrap-error")
				delete(b.statusOverrides, m.Name)
				delete(b.genericOverrides, m.Name)
				// The fixture's native agent reads this shared cluster snapshot.
				// Resume its real engine convergence loop after the CP restart.
				current, err := st.GetCluster(t.Context(), rc.Cluster.Ref())
				if err != nil {
					t.Fatal(err)
				}
				*rc.Cluster = *current
				converge(t, p, rc)
				if err = st.UpdateClusterState(t.Context(), rc.Cluster); err != nil {
					t.Fatal(err)
				}
				observe(domain.PhaseSucceeded, "")
			}
		})
	}
}
