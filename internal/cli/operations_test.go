// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package cli

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/pkg/client"
)

func TestOperationCancellationDispatch(t *testing.T) {
	called := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if r.Method != "POST" || r.URL.Path != "/api/v1/operations/task/cancel" {
			t.Errorf("unexpected route %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"task","phase":"Cancelled"}`))
	}))
	defer server.Close()
	client, err := client.NewClient(server.URL + "/api/v1")
	if err != nil {
		t.Fatal(err)
	}
	response, err := dispatch(context.Background(), client, client, "cancelOperation", []string{"task"}, map[string]any{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if !called || response.StatusCode != http.StatusAccepted {
		t.Fatal(called, response.StatusCode)
	}
}

func TestEncryptionRotationOperationListAndWait(t *testing.T) {
	const operation = `{"id":"rotate-1","namespace":"default","cluster":"orders","type":"encryption-rotate","phase":"Succeeded","message":"Encryption keys rotated","target":{"kind":"cluster","name":"orders"},"createdAt":"2026-01-01T00:00:00Z"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/operations" {
			_, _ = w.Write([]byte(`{"items":[` + operation + `]}`))
		} else if r.URL.Path == "/api/v1/operations/rotate-1" {
			_, _ = w.Write([]byte(operation))
		} else {
			t.Errorf("unexpected operation route %s", r.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	for _, args := range [][]string{{"operations", "list"}, {"operations", "wait", "rotate-1"}} {
		code, out, stderr := runCLI(t, server.URL, "", false, args...)
		if code != 0 || !strings.Contains(out, "encryption-rotate") || !strings.Contains(out, "Encryption keys rotated") {
			t.Fatalf("%v: code=%d out=%s err=%s", args, code, out, stderr)
		}
	}
}
