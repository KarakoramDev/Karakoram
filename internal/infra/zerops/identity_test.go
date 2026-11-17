// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package zerops

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/infra"
)

func TestRecordedServiceIdentityAbsence(t *testing.T) {
	for _, kind := range []string{"live-omitted", "deleted", "wrong-name", "wrong-project", "wrong-id", "unclassified-404", "other-not-found", "unavailable"} {
		t.Run(kind, func(t *testing.T) {
			const id = "recorded-service"
			b := newTestBackend(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/service-stack"):
					_, _ = w.Write([]byte(`{"items":[]}`))
				case r.URL.Path == "/service-stack/"+id:
					switch kind {
					case "deleted":
						fakeError(w, http.StatusBadRequest, "serviceStackNotFound")
					case "unclassified-404":
						w.WriteHeader(http.StatusNotFound)
					case "other-not-found":
						fakeError(w, http.StatusNotFound, "appVersionNotFound")
					case "unavailable":
						fakeError(w, http.StatusServiceUnavailable, "serviceStackNotFound")
					default:
						s := ServiceStack{ID: id, Name: "member", ProjectID: "ExampleID0000000000077", Status: "RUNNING"}
						if kind == "wrong-name" {
							s.Name = "other"
						}
						if kind == "wrong-project" {
							s.ProjectID = "other"
						}
						if kind == "wrong-id" {
							s.ID = "other"
						}
						_ = json.NewEncoder(w).Encode(s)
					}
				default:
					t.Errorf("unexpected request: %s", r.URL.Path)
					w.WriteHeader(http.StatusInternalServerError)
				}
			})
			byName, err := b.GetService(t.Context(), "member")
			if err != nil || byName != nil {
				t.Fatalf("name omission fixture: %v %v", byName, err)
			}
			absent, err := infra.ConfirmServiceAbsent(t.Context(), b, "member", id)
			switch kind {
			case "live-omitted":
				if absent || err != nil {
					t.Fatalf("live recorded identity treated as deleted: %v %v", absent, err)
				}
			case "deleted":
				if !absent || err != nil {
					t.Fatalf("classified deletion rejected: %v %v", absent, err)
				}
			case "wrong-name", "wrong-project", "wrong-id":
				if absent || !errors.Is(err, infra.ErrConflict) {
					t.Fatalf("identity mismatch accepted: %v %v", absent, err)
				}
			default:
				if absent || err == nil {
					t.Fatalf("unproven deletion accepted: %v %v", absent, err)
				}
			}
		})
	}
}
