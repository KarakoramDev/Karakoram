// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package keybroker

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type memoryStore struct {
	mu           sync.Mutex
	paths        map[string][]Version
	fetches      int
	lists        int
	lastFetched  []Version
	puts         int
	deletes      int
	fail         bool
	conflict     bool
	fetchFail    bool
	fetchBounded bool
}

func newMemoryStore() *memoryStore { return &memoryStore{paths: map[string][]Version{}} }
func (s *memoryStore) Put(_ context.Context, mount, path string, n int, cas *int, data []byte) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.puts++
	if s.fail {
		return time.Time{}, errors.New("private storage error")
	}
	if s.conflict {
		return time.Time{}, ErrConflict
	}
	current := current(s.paths[path])
	if n != current+1 || cas != nil && *cas != current {
		return time.Time{}, ErrConflict
	}
	now := time.Now().UTC()
	s.paths[path] = append(s.paths[path], Version{Version: n, Data: append([]byte(nil), data...), CreatedAt: now})
	return now, nil
}
func (s *memoryStore) Delete(_ context.Context, mount, path string, ns []int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deletes++
	if s.fail {
		return errors.New("private storage error")
	}
	for _, n := range ns {
		if v := findVersion(s.paths[path], n); v != nil {
			now := time.Now().UTC()
			v.DeletedAt = &now
		}
	}
	return nil
}
func (s *memoryStore) Fetch(ctx context.Context, mount, path string) ([]Version, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fetches++
	deadline, ok := ctx.Deadline()
	s.fetchBounded = ok && time.Until(deadline) <= 5*time.Second
	if s.fail || s.fetchFail {
		return nil, errors.New("private storage error")
	}
	s.lastFetched = cloneVersions(s.paths[path])
	return s.lastFetched, nil
}

func (s *memoryStore) List(ctx context.Context, mount string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lists++
	if s.fail {
		return nil, errors.New("private storage error")
	}
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 5*time.Second {
		return nil, errors.New("unbounded catalogue request")
	}
	paths := make([]string, 0, len(s.paths))
	for path := range s.paths {
		paths = append(paths, path)
	}
	return paths, nil
}
func request(b *Broker, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("X-Vault-Token", "test-access")
	w := httptest.NewRecorder()
	b.handle(w, req)
	return w
}
func testBroker(t *testing.T, s Store) *Broker {
	t.Helper()
	b := New(Config{Mount: "keys", Token: "test-access"}, s, nil)
	t.Cleanup(func() { _ = b.Close() })
	return b
}
func decode(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}
func data(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	return decode(t, w)["data"].(map[string]any)
}

func TestRoutes(t *testing.T) {
	s := newMemoryStore()
	b := testBroker(t, s)
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"GET", "/v1/sys/health", "", http.StatusOK}, {"GET", "/v1/auth/token/lookup-self", "", http.StatusOK},
		{"GET", "/v1/sys/mounts/keys", "", http.StatusOK}, {"GET", "/v1/keys/config", "", http.StatusOK},
		{"GET", "/v1/sys/mounts/other", "", http.StatusNotFound}, {"GET", "/v1/other/config", "", http.StatusNotFound}, {"GET", "/v1/other/data/key", "", http.StatusNotFound},
		{"LIST", "/v1/keys/metadata/", "", http.StatusNotFound}, {"GET", "/v1/keys/metadata/?list=true", "", http.StatusNotFound},
		{"LIST", "/v1/keys/metadata", "", http.StatusNotFound}, {"GET", "/v1/keys/metadata?list=true", "", http.StatusNotFound},
		{"GET", "/v1/keys/metadata/unknown", "", http.StatusNotFound}, {"GET", "/v1/keys/data/unknown", "", http.StatusNotFound},
		{"POST", "/v1/keys/data/a", `{"data":{"key":"first"},"options":{"cas":0}}`, http.StatusOK},
		{"PUT", "/v1/keys/data/a", `{"data":{"key":"second"},"options":{"cas":1}}`, http.StatusOK},
		{"POST", "/v1/keys/data/a", `{"data":{"key":"bad"},"options":{"cas":0}}`, http.StatusBadRequest},
		{"POST", "/v1/keys/data/a", `{"data":{"key":"bad"},"options":{"cas":9}}`, http.StatusBadRequest},
		{"GET", "/v1/keys/data/a?version=1", "", http.StatusOK}, {"GET", "/v1/keys/data/a", "", http.StatusOK}, {"GET", "/v1/keys/metadata/a", "", http.StatusOK},
		{"POST", "/v1/keys/data/folder/child", `{"data":{"type":"AES","value":"value"}}`, http.StatusOK},
		{"LIST", "/v1/keys/metadata/", "", http.StatusOK}, {"GET", "/v1/keys/metadata/folder/?list=true", "", http.StatusOK},
		{"LIST", "/v1/keys/metadata", "", http.StatusOK}, {"GET", "/v1/keys/metadata?list=true", "", http.StatusOK},
		{"LIST", "/v1/keys/metadata//", "", http.StatusBadRequest}, {"GET", "/v1/keys/metadata/a//?list=true", "", http.StatusBadRequest},
		{"PATCH", "/v1/keys/data/a", "", http.StatusMethodNotAllowed}, {"POST", "/v1/keys/metadata/a", `{}`, http.StatusMethodNotAllowed},
		{"GET", "/v1/keys/missing/a", "", http.StatusNotFound}, {"GET", "/v1/keys/data/a?version=0", "", http.StatusBadRequest},
		{"GET", "/v1/keys/data/a?version=-1", "", http.StatusBadRequest}, {"GET", "/v1/keys/data/a?version=x", "", http.StatusBadRequest},
		{"GET", "/v1/keys/data/a?version=1&version=2", "", http.StatusBadRequest}, {"GET", "/v1/keys/data/a?version=99", "", http.StatusNotFound},
		{"DELETE", "/v1/keys/data/a", "", http.StatusNoContent}, {"GET", "/v1/keys/data/a", "", http.StatusOK}, {"GET", "/v1/keys/data/a?version=1", "", http.StatusOK},
		{"DELETE", "/v1/keys/data/absent", "", http.StatusNoContent},
	} {
		t.Run(tc.method+tc.path+tc.body, func(t *testing.T) {
			w := request(b, tc.method, tc.path, tc.body)
			if w.Code != tc.status {
				t.Fatalf("status %d want %d: %s", w.Code, tc.status, w.Body)
			}
			if w.Header().Get("Content-Type") != "application/json" {
				t.Fatal("missing JSON content type")
			}
			if tc.status >= http.StatusBadRequest && !(tc.path == "/v1/keys/data/a" && tc.method == "GET") {
				if _, ok := decode(t, w)["errors"]; !ok {
					t.Fatal("missing Vault errors")
				}
			}
		})
	}
	mount := decode(t, request(b, "GET", "/v1/sys/mounts/keys", ""))
	if mount["type"] != "kv" || mount["data"].(map[string]any)["options"].(map[string]any)["version"] != "2" {
		t.Fatal(mount)
	}
	cfg := data(t, request(b, "GET", "/v1/keys/config", ""))
	if cfg["cas_required"] != false || cfg["max_versions"] != float64(0) {
		t.Fatal(cfg)
	}
	keys := data(t, request(b, "LIST", "/v1/keys/metadata/", ""))["keys"]
	if !reflect.DeepEqual(keys, []any{"a", "folder/"}) {
		t.Fatal(keys)
	}
	if got := data(t, request(b, "GET", "/v1/keys/metadata/folder?list=true", ""))["keys"]; !reflect.DeepEqual(got, []any{"child"}) {
		t.Fatal(got)
	}
	meta := data(t, request(b, "GET", "/v1/keys/metadata/a", ""))
	if meta["current_version"] != float64(2) || meta["oldest_version"] != float64(1) {
		t.Fatal(meta)
	}
	versions := meta["versions"].(map[string]any)
	if versions["2"].(map[string]any)["deletion_time"] == "" || versions["1"].(map[string]any)["destroyed"] != false {
		t.Fatal(versions)
	}
	deleted := data(t, request(b, "GET", "/v1/keys/data/a?version=2", ""))
	if deleted["data"].(map[string]any)["key"] != "second" || deleted["metadata"].(map[string]any)["deletion_time"] != "" {
		t.Fatal(deleted)
	}
	for _, n := range []int{0, 2} {
		got, ok := b.Lookup("a", n)
		if !ok || got["key"] != "second" {
			t.Fatal(got, ok)
		}
	}
	got, _ := b.Lookup("a", 1)
	if got["key"] != "first" {
		t.Fatal(got)
	}
	if _, ok := b.Lookup("a", 99); ok {
		t.Fatal("found unknown version")
	}
}

func TestAuthLimitsAndValidation(t *testing.T) {
	b := testBroker(t, newMemoryStore())
	for _, path := range []string{"/v1/sys/health", "/v1/auth/token/lookup-self", "/v1/sys/mounts/keys", "/v1/keys/config", "/v1/keys/data/a", "/v1/keys/metadata/"} {
		for _, value := range []string{"", "wrong", "test-accesS"} {
			r := httptest.NewRequest("GET", path, nil)
			r.Header.Set("X-Vault-Token", value)
			w := httptest.NewRecorder()
			b.handle(w, r)
			if w.Code != http.StatusForbidden || w.Body.String() != "{\"errors\":[\"permission denied\"]}\n" {
				t.Fatal(w.Code, w.Body)
			}
		}
	}
	for _, path := range []string{"", "a//b", "..", "a/../b", "a/%2e%2e/b", "a/%5cb", strings.Repeat("a/", 32) + "a", strings.Repeat("a", 257)} {
		w := request(b, "GET", "/v1/keys/data/"+path, "")
		if w.Code != http.StatusBadRequest {
			t.Fatalf("path %q: %d", path, w.Code)
		}
	}
	for _, body := range []string{"", `[]`, `null`, `{"data":null}`, `{"data":[]}`, `{"data":{"key":"x"},"options":{"cas":-1}}`, `{"data":{"key":"x"},"options":{"cas":1.5}}`, `{"data":{}} trailing`} {
		if w := request(b, "POST", "/v1/keys/data/a", body); w.Code != http.StatusBadRequest {
			t.Fatalf("body %q: %d", body, w.Code)
		}
	}
	large := `{"data":{"key":"` + strings.Repeat("x", bodyLimit) + `"}}`
	for _, chunked := range []bool{false, true} {
		r := httptest.NewRequest("POST", "/v1/keys/data/a", strings.NewReader(large))
		if chunked {
			r.ContentLength = -1
		}
		r.Header.Set("X-Vault-Token", "test-access")
		w := httptest.NewRecorder()
		b.handle(w, r)
		if w.Code != http.StatusRequestEntityTooLarge {
			t.Fatal(w.Code)
		}
	}
	r := httptest.NewRequest("GET", "/v1/sys/health", strings.NewReader(large))
	r.ContentLength = -1
	r.Header.Set("X-Vault-Token", "test-access")
	w := httptest.NewRecorder()
	b.handle(w, r)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatal(w.Code)
	}
	exact := `{"data":{"key":"` + strings.Repeat("x", bodyLimit-len(`{"data":{"key":""}}`)) + `"}}`
	if w := request(b, "PUT", "/v1/keys/data/exact-limit", exact); w.Code != http.StatusOK {
		t.Fatal(w.Code, w.Body)
	}
}

func TestConflictRefreshAndWriteThrough(t *testing.T) {
	s := newMemoryStore()
	b := testBroker(t, s)
	other := testBroker(t, s)
	write := func(b *Broker, body string, intended int) {
		t.Helper()
		w := request(b, "POST", "/v1/keys/data/shared", body)
		if w.Code != intended {
			t.Fatal(w.Code, w.Body)
		}
	}
	write(other, `{"data":{"key":"one"}}`, http.StatusOK)
	write(b, `{"data":{"key":"wrong"},"options":{"cas":0}}`, http.StatusBadRequest)
	if got, _ := b.Lookup("shared", 0); got["key"] != "one" {
		t.Fatal(got)
	}
	write(other, `{"data":{"key":"two"}}`, http.StatusOK)
	write(b, `{"data":{"key":"three"}}`, http.StatusOK)
	if current(b.paths["shared"]) != 3 {
		t.Fatal("retry did not use refreshed version")
	}
	s.fail = true
	write(b, `{"data":{"key":"not published"}}`, http.StatusServiceUnavailable)
	if current(b.paths["shared"]) != 3 {
		t.Fatal("failed write published")
	}
	if w := request(b, "DELETE", "/v1/keys/data/shared", ""); w.Code != http.StatusServiceUnavailable {
		t.Fatal(w.Code)
	}
	if findVersion(b.paths["shared"], 0).DeletedAt != nil {
		t.Fatal("failed delete published")
	}
	if w := request(b, "GET", "/v1/keys/data/new", ""); w.Code != http.StatusServiceUnavailable || strings.Contains(w.Body.String(), "private") {
		t.Fatal(w.Code, w.Body)
	}
}

func TestCacheMissRefresh(t *testing.T) {
	s := newMemoryStore()
	b := testBroker(t, s)
	now := time.Now()
	s.paths["remote"] = []Version{{Version: 1, Data: []byte(`{"key":"remote"}`), CreatedAt: now}}
	if w := request(b, "GET", "/v1/keys/data/remote", ""); w.Code != http.StatusOK {
		t.Fatal(w.Code, w.Body)
	}
	s.paths["remote"] = append(s.paths["remote"], Version{Version: 2, Data: []byte(`{"key":"new"}`), CreatedAt: now})
	b.misses["remote"] = fetchAttempt{at: time.Now().Add(-time.Second)}
	if w := request(b, "GET", "/v1/keys/data/remote?version=2", ""); w.Code != http.StatusOK {
		t.Fatal(w.Code, w.Body)
	}
	before := s.fetches
	for range 10 {
		request(b, "GET", "/v1/keys/data/missing", "")
	}
	if s.fetches != before+1 {
		t.Fatal("negative lookup not rate limited", s.fetches)
	}
	for i := range 1100 {
		request(b, "GET", fmt.Sprintf("/v1/keys/data/missing-%d", i), "")
	}
	if len(b.misses) > 1024 || len(b.paths) != 1 {
		t.Fatal("unbounded miss cache")
	}
}

func TestConcurrentWrites(t *testing.T) {
	s := newMemoryStore()
	b := testBroker(t, s)
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			w := request(b, "POST", "/v1/keys/data/concurrent", `{"data":{"key":"x"}}`)
			if w.Code != http.StatusOK {
				t.Error(w.Code)
			}
		})
	}
	wg.Wait()
	if len(b.paths["concurrent"]) != 32 || len(s.paths["concurrent"]) != 32 {
		t.Fatal("lost writes")
	}
	for i, v := range s.paths["concurrent"] {
		if v.Version != i+1 {
			t.Fatal("nonconsecutive versions")
		}
	}
}

func TestCloseZeroesAndCopies(t *testing.T) {
	input := []byte(`{"key":"held"}`)
	b := New(Config{Mount: "keys", Token: "test-access"}, newMemoryStore(), map[string][]Version{"a": {{Version: 1, Data: input, CreatedAt: time.Now()}}})
	held := b.paths["a"][0].Data
	got, _ := b.Lookup("a", 0)
	got["key"] = "mutated"
	again, _ := b.Lookup("a", 0)
	if again["key"] != "held" {
		t.Fatal("lookup aliases broker")
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	for _, c := range held {
		if c != 0 {
			t.Fatal("plaintext retained")
		}
	}
	if input[0] != '{' {
		t.Fatal("modified caller's input")
	}
	if _, ok := b.Lookup("a", 0); ok {
		t.Fatal("lookup after close")
	}
	if w := request(b, "GET", "/v1/sys/health", ""); w.Code != http.StatusServiceUnavailable {
		t.Fatal(w.Code)
	}
}

func startTLSBroker(t *testing.T) (*Broker, string, []byte, *http.Client) {
	t.Helper()
	cert, ca, err := NewEphemeralTLS()
	if err != nil {
		t.Fatal(err)
	}
	b := New(Config{Mount: "keys", Token: "test-access", Certificate: cert}, newMemoryStore(), nil)
	var traceMu sync.Mutex
	var trace []string
	b.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		response := &statusResponse{ResponseWriter: w, status: http.StatusOK}
		b.handle(response, r)
		traceMu.Lock()
		trace = append(trace, fmt.Sprintf("%s %s: %d", r.Method, r.URL.Path, response.status))
		traceMu.Unlock()
	})
	t.Cleanup(func() {
		if t.Failed() {
			traceMu.Lock()
			defer traceMu.Unlock()
			t.Logf("broker routes (no bodies):\n%s", strings.Join(trace, "\n"))
		}
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- b.Serve(ln) }()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		t.Fatal("invalid CA")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	t.Cleanup(func() {
		transport.CloseIdleConnections()
		_ = b.Close()
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	})
	return b, "https://" + ln.Addr().String(), ca, client
}
func TestTLSAndListener(t *testing.T) {
	_, url, ca, client := startTLSBroker(t)
	req, _ := http.NewRequest("GET", url+"/v1/sys/health", nil)
	req.Header.Set("X-Vault-Token", "test-access")
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	if res.StatusCode != http.StatusOK {
		t.Fatal(res.StatusCode)
	}
	cert, ca2, err := NewEphemeralTLS()
	if err != nil {
		t.Fatal(err)
	}
	if string(ca) == string(ca2) {
		t.Fatal("CA reused")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"127.0.0.1", "::1", "localhost"} {
		if err := leaf.VerifyHostname(name); err != nil {
			t.Fatal(err)
		}
	}
	b := testBroker(t, newMemoryStore())
	ln, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := b.Serve(ln); err == nil {
		t.Fatal("accepted wildcard listener")
	}
}

func TestConflictFailureAndRetryBound(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cas       bool
		fetchFail bool
		status    int
		puts      int
	}{
		{"cas", true, false, http.StatusBadRequest, 1},
		{"no-cas", false, false, http.StatusBadRequest, 2},
		{"refresh-fails", false, true, http.StatusServiceUnavailable, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMemoryStore()
			s.conflict = true
			s.fetchFail = tc.fetchFail
			b := testBroker(t, s)
			body := `{"data":{"key":"x"}}`
			if tc.cas {
				body = `{"data":{"key":"x"},"options":{"cas":0}}`
			}
			w := request(b, "PUT", "/v1/keys/data/conflict", body)
			if w.Code != tc.status || s.puts != tc.puts || s.fetches != tc.puts || !s.fetchBounded {
				t.Fatalf("status=%d puts=%d fetches=%d bounded=%t", w.Code, s.puts, s.fetches, s.fetchBounded)
			}
			if tc.status == http.StatusBadRequest && !strings.Contains(w.Body.String(), casError) {
				t.Fatal(w.Body)
			}
		})
	}
}

func TestFailedFetchRemainsUnavailableDuringThrottle(t *testing.T) {
	s := newMemoryStore()
	s.fetchFail = true
	b := testBroker(t, s)
	for range 3 {
		if w := request(b, "GET", "/v1/keys/data/missing", ""); w.Code != http.StatusServiceUnavailable {
			t.Fatal(w.Code, w.Body)
		}
	}
	if s.fetches != 1 {
		t.Fatal("failed fetch not rate limited")
	}
}

func TestServeAfterClose(t *testing.T) {
	cert, _, err := NewEphemeralTLS()
	if err != nil {
		t.Fatal(err)
	}
	b := New(Config{Mount: "keys", Token: "test-access", Certificate: cert}, newMemoryStore(), nil)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := b.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		t.Fatal(err)
	}
}

type gatedStore struct {
	*memoryStore
	started chan struct{}
	release chan struct{}
}

func (s *gatedStore) Put(ctx context.Context, mount, path string, n int, cas *int, value []byte) (time.Time, error) {
	close(s.started)
	select {
	case <-s.release:
		return s.memoryStore.Put(ctx, mount, path, n, cas, value)
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	}
}

func TestAcknowledgementWaitsForPersistence(t *testing.T) {
	s := &gatedStore{memoryStore: newMemoryStore(), started: make(chan struct{}), release: make(chan struct{})}
	b := testBroker(t, s)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := httptest.NewRequest("POST", "/v1/keys/data/durable", strings.NewReader(`{"data":{"key":"x"}}`)).WithContext(ctx)
	r.Header.Set("X-Vault-Token", "test-access")
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		b.handle(w, r)
		done <- w
	}()
	<-s.started
	select {
	case <-done:
		t.Fatal("acknowledged before persistence")
	default:
	}
	close(s.release)
	w := <-done
	if w.Code != http.StatusOK || len(s.paths["durable"]) != 1 {
		t.Fatal(w.Code, w.Body)
	}
}

type statusResponse struct {
	http.ResponseWriter
	status int
}

func (w *statusResponse) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func TestCatalogueRefreshAndOfflineCache(t *testing.T) {
	s := newMemoryStore()
	b := testBroker(t, s)
	_, _ = s.Put(t.Context(), "keys", "remote/first", 1, nil, []byte(`{"key":"one"}`))
	assertKeys := func(w *httptest.ResponseRecorder, want []any) {
		t.Helper()
		if w.Code != http.StatusOK || !reflect.DeepEqual(data(t, w)["keys"], want) {
			t.Fatalf("catalogue: %d %s", w.Code, w.Body)
		}
	}
	assertKeys(request(b, "LIST", "/v1/keys/metadata/remote", ""), []any{"first"})
	_, _ = s.Put(t.Context(), "keys", "remote/imported", 1, nil, []byte(`{"key":"two"}`))
	_ = s.Delete(t.Context(), "keys", "remote/imported", []int{1})
	request(b, "LIST", "/v1/keys/metadata", "")
	if s.lists != 1 {
		t.Fatal("LIST was not rate limited")
	}
	b.listedAt = time.Time{}
	assertKeys(request(b, "LIST", "/v1/keys/metadata/remote", ""), []any{"first", "imported"})
	s.fail = true
	b.listedAt = time.Time{}
	assertKeys(request(b, "LIST", "/v1/keys/metadata/remote", ""), []any{"first", "imported"})
	if !b.listFailed {
		t.Fatal("outage was not recorded")
	}
	s.fail = false
	b.listedAt = time.Time{}
	assertKeys(request(b, "LIST", "/v1/keys/metadata/remote", ""), []any{"first", "imported"})
	if b.listFailed {
		t.Fatal("outage did not recover")
	}
}

func TestLookupContextFetchesRetainedVersionsAndZeroesInput(t *testing.T) {
	s := newMemoryStore()
	b := testBroker(t, s)
	_, _ = s.Put(t.Context(), "keys", "remote", 1, nil, []byte(`{"key":"retained"}`))
	_ = s.Delete(t.Context(), "keys", "remote", []int{1})
	got, ok := b.LookupContext(t.Context(), "remote", 1)
	if !ok || got["key"] != "retained" {
		t.Fatal("retained version unavailable", got)
	}
	for _, v := range s.lastFetched {
		for _, c := range v.Data {
			if c != 0 {
				t.Fatal("fetched plaintext was not zeroed")
			}
		}
	}
	if got, ok := b.Lookup("remote", 1); !ok || got["key"] != "retained" {
		t.Fatal("zeroing input corrupted broker cache")
	}
	_, _ = s.Put(t.Context(), "keys", "remote", 2, nil, []byte(`{"key":"new-version"}`))
	b.misses = make(map[string]fetchAttempt)
	if got, ok := b.LookupContext(t.Context(), "remote", 2); !ok || got["key"] != "new-version" {
		t.Fatal("missing version was not fetched")
	}
}

func TestClosedBrokerRejectsBearer(t *testing.T) {
	b := New(Config{Mount: "karakoram", Token: "session-bearer"}, nil, nil)
	request := func(want int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/v1/auth/token/lookup-self", nil)
		req.Header.Set("X-Vault-Token", "session-bearer")
		response := httptest.NewRecorder()
		b.handle(response, req)
		if response.Code != want {
			t.Fatalf("broker status = %d, want %d", response.Code, want)
		}
	}
	request(http.StatusOK)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// Agent clear closes the listener as well. Exercise the exact closed-handler
	// response independently of the connection-refused network outcome.
	request(http.StatusServiceUnavailable)
}
