// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

func TestEncryptionRotationPersistsMemberProgress(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "persistence-failure"}[fail], func(t *testing.T) {
			p, rc, _ := setup(t, "single")
			s := converge(t, p, rc)
			calls, receipts := 0, 0
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/postgres/status":
					_ = json.NewEncoder(w).Encode(pgspec.StatusResponse{Role: "standalone", Running: true})
				case "/v1/postgres/encryption-rotate":
					calls++
					_, _ = w.Write([]byte("{}"))
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			rc.Agents = fakeAgents{url: server.URL, ca: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})}
			rc.RotationProgress = func(_ context.Context, member string) error {
				receipts++
				if calls != 1 || member != s.data()[0].Name {
					t.Fatalf("incorrect member receipt %s after %d rotations", member, calls)
				}
				if fail {
					return errors.New("checkpoint write failed")
				}
				return nil
			}
			err := p.RotateEngineKeys(t.Context(), rc)
			if receipts != 1 || calls != 1 || (err != nil) != fail {
				t.Fatalf("rotations=%d receipts=%d err=%v", calls, receipts, err)
			}
			if fail && !strings.Contains(err.Error(), "receipt persistence failed") {
				t.Fatal(err)
			}
		})
	}
}
