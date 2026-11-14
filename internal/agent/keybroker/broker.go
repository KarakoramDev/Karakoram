// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

// Package keybroker provides the loopback Vault KV v2 subset used by database engines.
// Versions are persisted before publication and tombstones retain their key material.
package keybroker

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Version holds one plaintext JSON object, including tombstoned key material.
type Version struct {
	Version   int
	Data      []byte
	CreatedAt time.Time
	DeletedAt *time.Time
}

// Store persists writes before acknowledgement and retains deleted versions.
// Fetch returns all versions of one path, including their deletion timestamps.
type Store interface {
	Put(context.Context, string, string, int, *int, []byte) (time.Time, error)
	Delete(context.Context, string, string, []int) error
	Fetch(context.Context, string, string) ([]Version, error)
	// List returns all retained paths for the mount, including tombstones.
	List(context.Context, string) ([]string, error)
}

var ErrConflict = errors.New("keybroker: version conflict")

type Config struct {
	Mount       string
	Token       string
	Certificate tls.Certificate
}

type Broker struct {
	mu         sync.Mutex
	mount      string
	token      [32]byte
	valid      bool
	store      Store
	paths      map[string][]Version
	misses     map[string]fetchAttempt
	catalogue  map[string]struct{}
	listedAt   time.Time
	listFailed bool
	server     *http.Server
	closed     bool
}

type fetchAttempt struct {
	at     time.Time
	failed bool
}

const bodyLimit = 64 << 10
const casError = "check-and-set parameter did not match the current version"

// New copies initial key data; the caller can immediately zero its input buffers.
// Only cfg.Mount is exposed, and an empty token fails authentication closed.
func New(cfg Config, store Store, initial map[string][]Version) *Broker {
	b := &Broker{mount: cfg.Mount, token: sha256.Sum256([]byte(cfg.Token)), valid: cfg.Token != "" && validPath(cfg.Mount, false) && !strings.Contains(cfg.Mount, "/"), store: store, paths: make(map[string][]Version), misses: make(map[string]fetchAttempt)}
	for path, versions := range initial {
		if validPath(path, false) {
			b.paths[path] = cloneVersions(versions)
		}
	}
	b.catalogue = make(map[string]struct{}, len(b.paths))
	for path := range b.paths {
		b.catalogue[path] = struct{}{}
	}
	b.server = &http.Server{Handler: http.HandlerFunc(b.handle), TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cfg.Certificate}}, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10, ErrorLog: log.New(io.Discard, "", 0)}
	return b
}

// Serve wraps a loopback TCP listener in TLS and serves until Close is called.
func (b *Broker) Serve(ln net.Listener) error {
	host, _, err := net.SplitHostPort(ln.Addr().String())
	if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("keybroker: listener must be loopback TCP")
	}
	return b.server.ServeTLS(ln, "", "")
}

// Close stops serving and zeroes every plaintext version owned by the broker.
func (b *Broker) Close() error {
	err := b.server.Close()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	for _, versions := range b.paths {
		zeroVersions(versions)
	}
	clear(b.paths)
	clear(b.misses)
	clear(b.catalogue)
	clear(b.token[:])
	return err
}

// Lookup returns a detached JSON object, including deleted versions. Version zero
// selects the latest cached version; Lookup never performs a remote fetch.
func (b *Broker) Lookup(path string, version int) (map[string]any, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, false
	}
	v := findVersion(b.paths[path], version)
	if v == nil {
		return nil, false
	}
	var data map[string]any
	if json.Unmarshal(v.Data, &data) != nil || data == nil {
		return nil, false
	}
	return data, true
}

// LookupContext fetches absent paths or versions from storage, including retained
// tombstones. Returned JSON is detached from the broker's plaintext buffers.
func (b *Broker) LookupContext(ctx context.Context, path string, version int) (map[string]any, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || !validPath(path, false) || version < 0 {
		return nil, false
	}
	if findVersion(b.paths[path], version) == nil {
		if err := b.refresh(ctx, path, false); err != nil {
			return nil, false
		}
	}
	v := findVersion(b.paths[path], version)
	if v == nil {
		return nil, false
	}
	var data map[string]any
	if json.Unmarshal(v.Data, &data) != nil || data == nil {
		return nil, false
	}
	return data, true
}

func validPath(path string, prefix bool) bool {
	if prefix {
		if path == "" {
			return true
		}
		path = strings.TrimSuffix(path, "/")
	}
	if len(path) == 0 || len(path) > 1024 || strings.Count(path, "/") >= 32 {
		return false
	}
	for _, part := range strings.Split(path, "/") {
		if part == "" || strings.Contains(part, "..") || len(part) > 256 {
			return false
		}
		for _, c := range part {
			if c < 33 || c == 127 || c == '\\' {
				return false
			}
		}
	}
	return true
}

func cloneVersions(in []Version) []Version {
	out := make([]Version, len(in))
	for i, v := range in {
		out[i] = v
		out[i].Data = append([]byte(nil), v.Data...)
		if v.DeletedAt != nil {
			t := *v.DeletedAt
			out[i].DeletedAt = &t
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	return out
}
func zeroVersions(vs []Version) {
	for i := range vs {
		clear(vs[i].Data)
	}
}
func findVersion(vs []Version, n int) *Version {
	if len(vs) == 0 {
		return nil
	}
	if n == 0 {
		return &vs[len(vs)-1]
	}
	for i := range vs {
		if vs[i].Version == n {
			return &vs[i]
		}
	}
	return nil
}
func current(vs []Version) int {
	if len(vs) == 0 {
		return 0
	}
	return vs[len(vs)-1].Version
}
func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
func metadata(v *Version) map[string]any {
	deleted := ""
	if v.DeletedAt != nil {
		deleted = stamp(*v.DeletedAt)
	}
	return map[string]any{"version": v.Version, "created_time": stamp(v.CreatedAt), "deletion_time": deleted, "destroyed": false, "custom_metadata": nil}
}
func reply(w http.ResponseWriter, status int, data any) {
	w.WriteHeader(status)
	if data != nil {
		_ = json.NewEncoder(w).Encode(data)
	}
}
func failure(w http.ResponseWriter, status int, message string) {
	reply(w, status, map[string]any{"errors": []string{message}})
}

// refresh is serialized with writes. Failed and negative lookups are bounded in
// time and memory, so arbitrary requested paths cannot overload the control plane.
func (b *Broker) refresh(ctx context.Context, path string, force bool) error {
	now := time.Now()
	if !force {
		if attempt, ok := b.misses[path]; ok && now.Sub(attempt.at) < 250*time.Millisecond {
			if attempt.failed {
				return errors.New("keybroker: storage unavailable")
			}
			return nil
		}
	}
	if len(b.misses) >= 1024 {
		oldest := path
		var when time.Time
		for p, t := range b.misses {
			if when.IsZero() || t.at.Before(when) {
				oldest = p
				when = t.at
			}
		}
		delete(b.misses, oldest)
	}
	b.misses[path] = fetchAttempt{at: now, failed: true}
	if b.store == nil {
		return errors.New("keybroker: storage unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	versions, err := b.store.Fetch(ctx, b.mount, path)
	defer zeroVersions(versions)
	if err != nil {
		return err
	}
	b.misses[path] = fetchAttempt{at: now}
	replacement := cloneVersions(versions)
	zeroVersions(b.paths[path])
	if len(replacement) == 0 {
		delete(b.paths, path)
	} else {
		b.paths[path] = replacement
		b.catalogue[path] = struct{}{}
	}
	return nil
}

func (b *Broker) handle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	supplied := sha256.Sum256([]byte(r.Header.Get("X-Vault-Token")))
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		failure(w, http.StatusServiceUnavailable, "broker closed")
		return
	}
	if !b.valid || subtle.ConstantTimeCompare(supplied[:], b.token[:]) != 1 {
		failure(w, http.StatusForbidden, "permission denied")
		return
	}
	if r.ContentLength > bodyLimit {
		failure(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, bodyLimit))
	defer clear(body)
	if err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			failure(w, http.StatusRequestEntityTooLarge, "request body too large")
		} else {
			failure(w, http.StatusBadRequest, "invalid request body")
		}
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/v1/sys/health" {
		reply(w, http.StatusOK, map[string]any{"initialized": true, "sealed": false, "standby": false, "performance_standby": false, "replication_performance_mode": "disabled", "replication_dr_mode": "disabled", "server_time_utc": time.Now().Unix()})
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/v1/auth/token/lookup-self" {
		reply(w, http.StatusOK, map[string]any{"data": map[string]any{"policies": []string{"default"}, "ttl": 0, "renewable": false, "type": "service"}})
		return
	}
	if r.Method == http.MethodGet && r.URL.Path == "/v1/sys/mounts/"+b.mount {
		mount := map[string]any{"type": "kv", "options": map[string]string{"version": "2"}}
		reply(w, http.StatusOK, map[string]any{"type": "kv", "options": mount["options"], "data": mount})
		return
	}
	base := "/v1/" + b.mount + "/"
	if !strings.HasPrefix(r.URL.Path, base) {
		failure(w, http.StatusNotFound, "no handler for route")
		return
	}
	route := strings.TrimPrefix(r.URL.Path, base)
	if route == "config" && r.Method == http.MethodGet {
		reply(w, http.StatusOK, map[string]any{"data": map[string]any{"max_versions": 0, "cas_required": false, "delete_version_after": "0s"}})
		return
	}
	kind, path, ok := strings.Cut(route, "/")
	list := kind == "metadata" && (r.Method == "LIST" || r.Method == http.MethodGet && r.URL.Query().Get("list") == "true")
	// MySQL lists the mount root without a trailing slash; pg_tde includes it.
	if !ok && list {
		ok = true
	}
	if !ok || (kind != "data" && kind != "metadata") {
		failure(w, http.StatusNotFound, "no handler for route")
		return
	}
	if !validPath(path, list) {
		failure(w, http.StatusBadRequest, "invalid key path")
		return
	}
	if list {
		b.refreshCatalogue(r.Context())
		b.list(w, path)
		return
	}
	switch {
	case kind == "metadata" && r.Method == http.MethodGet:
		if len(b.paths[path]) == 0 {
			if err := b.refresh(r.Context(), path, false); err != nil {
				failure(w, http.StatusServiceUnavailable, "storage unavailable")
				return
			}
		}
		vs := b.paths[path]
		if len(vs) == 0 {
			failure(w, http.StatusNotFound, "key not found")
			return
		}
		versions := make(map[string]any, len(vs))
		for i := range vs {
			versions[strconv.Itoa(vs[i].Version)] = metadata(&vs[i])
		}
		reply(w, http.StatusOK, map[string]any{"data": map[string]any{"current_version": current(vs), "oldest_version": vs[0].Version, "versions": versions, "created_time": stamp(vs[0].CreatedAt), "updated_time": stamp(vs[len(vs)-1].CreatedAt), "max_versions": 0, "cas_required": false, "delete_version_after": "0s"}})
	case kind == "data" && r.Method == http.MethodGet:
		n := 0
		if values, exists := r.URL.Query()["version"]; exists {
			var err error
			if len(values) != 1 {
				failure(w, http.StatusBadRequest, "invalid version")
				return
			}
			n, err = strconv.Atoi(values[0])
			if err != nil || n <= 0 {
				failure(w, http.StatusBadRequest, "invalid version")
				return
			}
		}
		if findVersion(b.paths[path], n) == nil {
			if err := b.refresh(r.Context(), path, false); err != nil {
				failure(w, http.StatusServiceUnavailable, "storage unavailable")
				return
			}
		}
		v := findVersion(b.paths[path], n)
		if v == nil {
			failure(w, http.StatusNotFound, "key not found")
			return
		}
		// The native read view retains retired keys for physical restores.
		// MySQL rejects data whose envelope marks it deleted even with HTTP 200.
		// The metadata endpoint and durable records still expose the tombstone.
		readMetadata := metadata(v)
		readMetadata["deletion_time"] = ""
		reply(w, http.StatusOK, map[string]any{"data": map[string]any{"data": json.RawMessage(v.Data), "metadata": readMetadata}})
	case kind == "data" && (r.Method == http.MethodPost || r.Method == http.MethodPut):
		b.put(w, r, path, body)
	case kind == "data" && r.Method == http.MethodDelete:
		if len(b.paths[path]) == 0 {
			if err := b.refresh(r.Context(), path, false); err != nil {
				failure(w, http.StatusServiceUnavailable, "storage unavailable")
				return
			}
		}
		v := findVersion(b.paths[path], 0)
		if v != nil && v.DeletedAt == nil {
			if b.store == nil || b.store.Delete(r.Context(), b.mount, path, []int{v.Version}) != nil {
				failure(w, http.StatusServiceUnavailable, "storage unavailable")
				return
			}
			now := time.Now().UTC()
			v.DeletedAt = &now
		}
		reply(w, http.StatusNoContent, nil)
	default:
		failure(w, http.StatusMethodNotAllowed, "unsupported operation")
	}
}

// refreshCatalogue bounds CP work across all LIST prefixes. A CP outage must not
// make a running engine lose its cached catalogue; log once per outage.
func (b *Broker) refreshCatalogue(ctx context.Context) {
	if time.Since(b.listedAt) < 250*time.Millisecond {
		return
	}
	b.listedAt = time.Now()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var paths []string
	var err error
	if b.store == nil {
		err = errors.New("keybroker: storage unavailable")
	} else {
		paths, err = b.store.List(ctx, b.mount)
	}
	if err != nil {
		if !b.listFailed {
			log.Print("keybroker: catalogue unavailable; serving cached paths")
		}
		b.listFailed = true
		return
	}
	b.listFailed = false
	clear(b.catalogue)
	for _, path := range paths {
		if validPath(path, false) {
			b.catalogue[path] = struct{}{}
		}
	}
}

func (b *Broker) list(w http.ResponseWriter, prefix string) {
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix != "" {
		prefix += "/"
	}
	keys := make(map[string]struct{})
	for path := range b.catalogue {
		if !strings.HasPrefix(path, prefix) {
			continue
		}
		rest := strings.TrimPrefix(path, prefix)
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			rest = rest[:i+1]
		}
		if rest != "" {
			keys[rest] = struct{}{}
		}
	}
	if len(keys) == 0 {
		failure(w, http.StatusNotFound, "no keys found")
		return
	}
	out := make([]string, 0, len(keys))
	for key := range keys {
		out = append(out, key)
	}
	sort.Strings(out)
	reply(w, http.StatusOK, map[string]any{"data": map[string]any{"keys": out}})
}

func (b *Broker) put(w http.ResponseWriter, r *http.Request, path string, body []byte) {
	var req struct {
		Data    json.RawMessage `json:"data"`
		Options struct {
			CAS *int `json:"cas"`
		} `json:"options"`
	}
	defer func() { clear(req.Data) }()
	if json.Unmarshal(body, &req) != nil || len(req.Data) == 0 || req.Data[0] != '{' || req.Options.CAS != nil && *req.Options.CAS < 0 {
		failure(w, http.StatusBadRequest, "invalid request body")
		return
	}
	for attempt := range 2 {
		n := current(b.paths[path])
		cas := req.Options.CAS
		if cas != nil && *cas != n {
			failure(w, http.StatusBadRequest, casError)
			return
		}
		if b.store == nil {
			failure(w, http.StatusServiceUnavailable, "storage unavailable")
			return
		}
		created, err := b.store.Put(r.Context(), b.mount, path, n+1, cas, req.Data)
		if errors.Is(err, ErrConflict) {
			if b.refresh(r.Context(), path, true) != nil {
				failure(w, http.StatusServiceUnavailable, "storage unavailable")
				return
			}
			if cas == nil && attempt == 0 {
				continue
			}
			failure(w, http.StatusBadRequest, casError)
			return
		}
		if err != nil {
			failure(w, http.StatusServiceUnavailable, "storage unavailable")
			return
		}
		v := Version{Version: n + 1, Data: append([]byte(nil), req.Data...), CreatedAt: created}
		b.paths[path] = append(b.paths[path], v)
		b.catalogue[path] = struct{}{}
		reply(w, http.StatusOK, map[string]any{"data": metadata(&v)})
		return
	}
}
