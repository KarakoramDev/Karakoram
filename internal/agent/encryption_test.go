// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/kms"
)

var registerEncryptionFake sync.Once

func encryptionClient(t *testing.T, handler http.HandlerFunc) *agentapi.Client {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	client, err := agentapi.NewClient(agentapi.ClientOptions{BaseURL: server.URL, Token: "member-fixture", CAPEM: ca})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}
func encryptionFixture(t *testing.T, handler http.HandlerFunc) *memberEncryption {
	t.Helper()
	registerEncryptionFake.Do(func() {
		kms.Register(kms.Plugin{Type: "agent-unlock-test", Normalize: func(j json.RawMessage) (json.RawMessage, error) { return j, nil }, ValidateCredential: func([]byte) error { return nil }, Open: func(context.Context, json.RawMessage, []byte) (kms.Keystore, error) { return nil, kms.ErrUnsupported }, Redeem: func(_ context.Context, _ json.RawMessage, h, aad []byte) ([]byte, error) {
			if !bytes.Equal(aad, encryption.WrapAAD("cluster-fixture", "entry")) {
				return nil, kms.ErrKeyMismatch
			}
			if string(h) == "spent" {
				return nil, kms.ErrDelegationSpent
			}
			return bytes.Clone(h), nil
		}})
	})
	root := bytes.Repeat([]byte{0x71}, 32)
	return &memberEncryption{cfg: agentapi.EncryptionConfig{Mode: encryption.ModeManual, ClusterUID: "cluster-fixture", Active: "entry", KMS: agentapi.EncryptionKMS{Type: "agent-unlock-test", Public: json.RawMessage(`{}`)}, Keyring: []agentapi.EncryptionKeyringEntry{{ID: "entry", ClusterUID: "cluster-fixture", KCV: encryption.KCV(root)}}}, client: encryptionClient(t, handler), dir: t.TempDir(), status: agentapi.EncryptionStatus{Session: encryptionSession, State: encryption.StateLocked, Since: time.Now()}, done: make(chan struct{})}
}
func delegation(w http.ResponseWriter, handle []byte) {
	_ = json.NewEncoder(w).Encode(agentapi.EncryptionUnlockResponse{Delegations: []agentapi.EncryptionDelegation{{Entry: "entry", Handle: handle}}})
}
func awaitEncryption(t *testing.T, m *memberEncryption, state string) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if m.snapshot().State == state {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("state = %s, want %s", m.snapshot().State, state)
}

func TestAuxiliaryConfigurationDoesNotArmEncryptionGate(t *testing.T) {
	for _, role := range []string{"proxy", "auth", "rest", "realtime", "storage", "gateway", "meta", "studio", "functions", "pooler", "analytics", "datamcp"} {
		t.Run(role, func(t *testing.T) {
			a := &nodeAgent{}
			a.ensureEncryption(agentapi.MemberConfig{Role: role})
			if a.Encryption() != nil {
				t.Fatal("auxiliary configuration armed encryption runtime")
			}
			if err := a.encryptionGate(); err != nil {
				t.Fatalf("auxiliary process blocked on database unlock: %v", err)
			}
		})
	}
}

func TestProxyDiscardsLegacyEncryptionGate(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	old := &memberEncryption{cancel: cancel, status: agentapi.EncryptionStatus{State: encryption.StateLocked}}
	a := &nodeAgent{encryption: old, sup: &supervisor{encryptionBlocked: true}}
	// Both an old cached encrypted config and the corrected fresh config must
	// avoid creating an unlock dependency for a proxy.
	a.ensureEncryption(agentapi.MemberConfig{Role: "proxy", Encryption: &agentapi.EncryptionConfig{Mode: "manual"}})
	if ctx.Err() == nil || a.Encryption() != nil || a.encryptionGate() != nil || a.sup.encryptionBlocked || !a.encryptionRecovery {
		t.Fatal("legacy proxy encryption gate was not retired")
	}
	a.suspendEncryptionEngines(old)
	if a.sup.encryptionBlocked {
		t.Fatal("retired encryption worker suspended corrected proxy")
	}
	a.ensureEncryption(agentapi.MemberConfig{Role: "proxy"})
	if a.encryptionGate() != nil {
		t.Fatal("corrected proxy configuration armed encryption gate")
	}
}
func TestEncryptionUnlockLoadAndStore(t *testing.T) {
	root := bytes.Repeat([]byte{0x71}, 32)
	key, _ := encryption.Derive(root, "cluster-fixture", encryption.PurposeKV)
	plain := []byte(`{"key":"engine-fixture"}`)
	sealed, _ := encryption.SealRecord(key, plain, encryption.RecordAAD("cluster-fixture", "entry", encryption.BrokerMount, "engine", 1))
	record := agentapi.EncryptionKVRecord{Mount: encryption.BrokerMount, Path: "engine", Entry: "entry", Version: 1, Sealed: sealed, CreatedAt: time.Now()}
	var puts atomic.Int32
	m := encryptionFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == agentapi.EncryptionUnlockPath:
			var in agentapi.EncryptionUnlockRequest
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Session == "" || in.Session != encryptionSession {
				t.Error("unlock request is not bound to this agent process")
			}
			delegation(w, root)
		case r.URL.Path == agentapi.EncryptionKVPath && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(agentapi.EncryptionKVList{Records: []agentapi.EncryptionKVRecord{record}})
		case r.URL.Path == agentapi.EncryptionKVPathsPath:
			if r.URL.Query().Get("mount") != encryption.BrokerMount {
				t.Error("missing catalogue mount")
			}
			_ = json.NewEncoder(w).Encode(agentapi.EncryptionKVPaths{Paths: []string{"engine", "remote"}})
		case r.Method == http.MethodPut:
			if puts.Add(1) > 1 {
				w.WriteHeader(http.StatusConflict)
				return
			}
			var in agentapi.EncryptionKVPut
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				t.Error(err)
			}
			opened, err := encryption.OpenRecord(key, in.Sealed, encryption.RecordAAD("cluster-fixture", "entry", in.Mount, in.Path, in.Version))
			if err != nil || !bytes.Equal(opened, plain) {
				t.Error("write-through record failed authentication")
			}
			encryption.Zero(opened)
			_ = json.NewEncoder(w).Encode(record)
		case r.URL.Path == agentapi.EncryptionKVDeletePath:
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Error("unexpected encryption request")
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	defer m.clear()
	if err := m.unlock(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !m.Ready() {
		t.Fatal("broker not ready")
	}
	if value, ok := m.EngineKey(encryption.BrokerMount, "engine", 1); !ok || value["key"] != "engine-fixture" {
		t.Fatal("initial records not loaded")
	}
	if paths, err := m.List(t.Context(), encryption.BrokerMount); err != nil || len(paths) != 2 || paths[1] != "remote" {
		t.Fatal("authoritative catalogue failed", paths, err)
	}
	if m.snapshot().Session != encryptionSession {
		t.Fatal("status omitted process session")
	}
	for path, mode := range map[string]os.FileMode{m.CAFile(): 0644, m.TokenFile(): 0600} {
		info, err := os.Stat(path)
		if err != nil || info.Mode().Perm() != mode {
			t.Fatalf("broker file mode: %v", err)
		}
	}
	backup, err := m.BackupKey("", encryption.PurposeXtraBackup)
	if err != nil || len(backup) != 32 {
		t.Fatal("backup derivation failed")
	}
	encryption.Zero(backup)
	if _, err := m.Put(t.Context(), encryption.BrokerMount, "engine", 2, nil, plain); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Put(t.Context(), encryption.BrokerMount, "engine", 2, nil, plain); !errors.Is(err, keybroker.ErrConflict) {
		t.Fatal("conflict not typed", err)
	}
	versions, err := m.Fetch(t.Context(), encryption.BrokerMount, "engine")
	if err != nil || len(versions) != 1 || !bytes.Equal(versions[0].Data, plain) {
		t.Fatal("fetch failed", err)
	}
	for _, v := range versions {
		encryption.Zero(v.Data)
	}
	if err := m.Delete(t.Context(), encryption.BrokerMount, "engine", nil); err != nil {
		t.Fatal(err)
	}
	held := m.roots["entry"]
	m.clear()
	if !bytes.Equal(held, make([]byte, 32)) || m.Ready() {
		t.Fatal("close retained key material")
	}
}
func TestEncryptionUnlockFailures(t *testing.T) {
	for _, tt := range []struct {
		name   string
		status int
		handle []byte
		target error
	}{{"locked", 423, nil, nil}, {"unreachable", 503, nil, nil}, {"denied", 502, nil, nil}, {"spent", 200, []byte("spent"), kms.ErrDelegationSpent}, {"mismatch", 200, bytes.Repeat([]byte{1}, 32), kms.ErrKeyMismatch}} {
		t.Run(tt.name, func(t *testing.T) {
			m := encryptionFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if tt.status != 200 {
					w.WriteHeader(tt.status)
					_, _ = io.WriteString(w, `{"error":"sensitive-body-fixture"}`)
					return
				}
				delegation(w, tt.handle)
			})
			defer m.clear()
			err := m.unlock(t.Context())
			if err == nil {
				t.Fatal("failure accepted")
			}
			if tt.target != nil && !errors.Is(err, tt.target) {
				t.Fatal(err)
			}
			if strings.Contains(err.Error(), "sensitive-body") {
				t.Fatal("response body leaked")
			}
			if m.Ready() {
				t.Fatal("failure started broker")
			}
		})
	}
}
func TestEncryptionLockedPollAndStatus(t *testing.T) {
	var requests atomic.Int32
	m := encryptionFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == agentapi.EncryptionUnlockPath {
			if requests.Add(1) == 1 {
				w.WriteHeader(http.StatusLocked)
				return
			}
			delegation(w, bytes.Repeat([]byte{0x71}, 32))
			return
		}
		_ = json.NewEncoder(w).Encode(agentapi.EncryptionKVList{})
	})
	ctx, cancel := context.WithCancel(t.Context())
	m.cancel = cancel
	go m.run(ctx)
	defer m.close()
	awaitEncryption(t, m, encryption.StateLocked)
	awaitEncryption(t, m, encryption.StateUnlocked)
	a := &nodeAgent{encryption: m, sup: newSupervisor(io.Discard), o: Options{DataDir: t.TempDir()}, started: time.Now()}
	if s := a.status(t.Context()).Encryption; s == nil || s.State != encryption.StateUnlocked || !s.BrokerReady || len(s.Unlocked) != 1 {
		t.Fatal("status missing encryption")
	}
	if requests.Load() != 2 {
		t.Fatal("unlock poll count", requests.Load())
	}
}
func TestEncryptionStartGatesAndStartupHealth(t *testing.T) {
	a, c, _ := fakeNode(t, "/does-not-exist")
	a.encryption = &memberEncryption{status: agentapi.EncryptionStatus{State: encryption.StateLocked}}
	n := &Node{a: a, applyConfig: &c}
	var retry *RetryableApplyError
	if err := n.beforeStart(t.Context(), "worker"); !errors.As(err, &retry) || !errors.Is(err, errEncryptionLocked) {
		t.Fatal("custom start not gated", err)
	}
	a.sup.beforeStart = a.encryptionGate
	a.sup.configure("mongod", processSpec{binary: "/does-not-exist"})
	if err := a.sup.action(t.Context(), "mongod", "start"); !errors.As(err, &retry) {
		t.Fatal("built-in start not gated", err)
	}
	if err := a.startupHealth(); err != nil {
		t.Fatal("locked agent failed platform startup", err)
	}
	if (&Node{a: &nodeAgent{}}).Encryption() != nil {
		t.Fatal("unencrypted runtime is not nil")
	}
}
func TestEncryptionNoKeyMaterialInApplyLogs(t *testing.T) {
	var logs bytes.Buffer
	a, c, _ := fakeNode(t, "/does-not-exist")
	a.o.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	root := bytes.Repeat([]byte{0x71}, 32)
	a.encryption = &memberEncryption{status: agentapi.EncryptionStatus{State: encryption.StateLocked}}
	_, _ = a.apply(t.Context(), c)
	for _, value := range []string{string(root), base64.StdEncoding.EncodeToString(root), "sensitive-body-fixture"} {
		if strings.Contains(logs.String(), value) {
			t.Fatal("key material in logs")
		}
	}
}

func TestEncryptionFailureStateProjection(t *testing.T) {
	for _, tt := range []struct {
		name, state, reason string
		status              int
		handle              []byte
	}{
		{"unreachable", encryption.StateKMSUnreachable, "key service unavailable", http.StatusServiceUnavailable, nil},
		{"missing-key", encryption.StateKMSKeyNotFound, "configured KMS key not found", http.StatusFailedDependency, nil},
		{"spent", encryption.StateLocked, "delegation already redeemed or expired", http.StatusOK, []byte("spent")},
		{"mismatch", encryption.StateKeyMismatch, "key verification failed", http.StatusOK, bytes.Repeat([]byte{2}, 32)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := encryptionFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if tt.status != http.StatusOK {
					w.WriteHeader(tt.status)
					if tt.status == http.StatusFailedDependency {
						_ = json.NewEncoder(w).Encode(map[string]string{"code": agentapi.EncryptionErrKMSKeyNotFound, "message": "sensitive-upstream"})
					}
					return
				}
				delegation(w, tt.handle)
			})
			ctx, cancel := context.WithCancel(t.Context())
			m.cancel = cancel
			go m.run(ctx)
			defer m.close()
			deadline := time.Now().Add(time.Second)
			for time.Now().Before(deadline) {
				s := m.snapshot()
				if s.State == tt.state && s.Reason == tt.reason {
					if s.BrokerReady || len(s.Unlocked) != 0 {
						t.Fatal("failed unlock retained readiness")
					}
					return
				}
				time.Sleep(time.Millisecond)
			}
			t.Fatalf("state projection: %#v", m.snapshot())
		})
	}
}

func TestEncryptionUnreachableBackoff(t *testing.T) {
	attempts := make(chan time.Time, 4)
	m := encryptionFixture(t, func(w http.ResponseWriter, r *http.Request) {
		attempts <- time.Now()
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	ctx, cancel := context.WithCancel(t.Context())
	m.cancel = cancel
	go m.run(ctx)
	defer m.close()
	var previous time.Time
	for i := range 3 {
		select {
		case at := <-attempts:
			if i > 0 {
				minimum := 5 * time.Second
				if i == 2 {
					minimum = 10 * time.Second
				}
				if at.Sub(previous) < minimum {
					t.Fatal("KMS retry did not back off", at.Sub(previous))
				}
			}
			previous = at
		case <-time.After(12 * time.Second):
			t.Fatal("KMS retry stalled")
		}
	}
}

func TestEncryptionClientErrorCodes(t *testing.T) {
	for _, tt := range []struct {
		status int
		code   string
	}{
		{http.StatusLocked, agentapi.EncryptionErrLocked},
		{http.StatusServiceUnavailable, agentapi.EncryptionErrKMSUnreachable},
		{http.StatusBadGateway, agentapi.EncryptionErrKMSDenied},
		{http.StatusConflict, agentapi.EncryptionErrConflict},
		{http.StatusNotFound, agentapi.EncryptionErrNotEncrypted},
	} {
		client := encryptionClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tt.status)
			_, _ = io.WriteString(w, `{"error":"sensitive-body-fixture"}`)
		})
		_, err := client.EncryptionUnlock(t.Context(), agentapi.EncryptionUnlockRequest{})
		var remote *agentapi.EncryptionError
		if !errors.As(err, &remote) || remote.Code != tt.code || remote.StatusCode != tt.status {
			t.Fatalf("wrong typed error: %v", err)
		}
		if strings.Contains(err.Error(), "sensitive-body-fixture") {
			t.Fatal("remote diagnostic escaped")
		}
	}
}

func TestEncryptionUnlockWakesRetainedApply(t *testing.T) {
	a, c, e := fakeNode(t, "/does-not-exist")
	a.encryptionWake = make(chan struct{}, 1)
	a.applyRetry = &c
	called := make(chan struct{}, 1)
	e.onApply = func(*Node, agentapi.MemberConfig) error {
		called <- struct{}{}
		return errors.New("fixture apply complete")
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); a.retryApplies(ctx) }()
	defer func() { cancel(); <-done }()
	a.encryptionWake <- struct{}{}
	select {
	case <-called:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("unlock did not bypass apply backoff")
	}
}

func TestEncryptionMalformedResponseIsRedacted(t *testing.T) {
	client := encryptionClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"delegations":[{"entry":12345678901234567890}]}`)
	})
	_, err := client.EncryptionUnlock(t.Context(), agentapi.EncryptionUnlockRequest{})
	if err == nil || strings.Contains(err.Error(), "12345678901234567890") {
		t.Fatalf("malformed response was not safely rejected: %v", err)
	}
}

func TestEncryptionDelegationBindingMismatch(t *testing.T) {
	m := encryptionFixture(t, func(w http.ResponseWriter, r *http.Request) {
		delegation(w, bytes.Repeat([]byte{0x71}, 32))
	})
	m.cfg.Keyring[0].ClusterUID = "different-cluster"
	defer m.clear()
	if err := m.unlock(t.Context()); !errors.Is(err, kms.ErrKeyMismatch) {
		t.Fatalf("wrong delegation binding was not rejected: %v", err)
	}
	if m.Ready() {
		t.Fatal("wrong delegation binding unlocked member")
	}
}

func TestEncryptionBrokerReservesIdentityOnListenerRecovery(t *testing.T) {
	cert, ca, err := keybroker.NewEphemeralTLS()
	if err != nil {
		t.Fatal(err)
	}
	b := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: "recovery-access", Certificate: cert}, nil, map[string][]keybroker.Version{"retained": {{Version: 1, Data: []byte(`{"key":"retained"}`)}}})
	m := &memberEncryption{broker: b, token: "recovery-access", serveDone: make(chan error, 1), status: agentapi.EncryptionStatus{State: encryption.StateUnlocked, BrokerReady: true}}
	defer m.clear()
	ln, err := net.Listen("tcp", encryption.BrokerAddress)
	if err != nil {
		t.Fatal(err)
	}
	go m.serveBroker(b, ln, m.serveDone)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- m.superviseBroker(ctx) }()
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca)
	transport := &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	health := func() bool {
		req, _ := http.NewRequest("GET", m.BrokerURL()+"/v1/sys/health", nil)
		req.Header.Set("X-Vault-Token", "recovery-access")
		response, err := client.Do(req)
		if err != nil {
			return false
		}
		response.Body.Close()
		return response.StatusCode == http.StatusOK
	}
	if !health() {
		t.Fatal("initial listener unavailable")
	}
	_ = ln.Close()
	// The same member remains unlocked, but engine start admission must close
	// throughout the listener-rebind delay.
	withdrawDeadline := time.Now().Add(time.Second)
	for m.Ready() {
		if time.Now().After(withdrawDeadline) {
			t.Fatal("listener failure did not withdraw readiness")
		}
		time.Sleep(time.Millisecond)
	}
	a := &nodeAgent{encryption: m}
	if err := a.encryptionGate(); !errors.Is(err, errEncryptionLocked) {
		t.Fatal("engine start gate admitted during listener outage", err)
	}
	if m.snapshot().State != encryption.StateUnlocked || m.Token() != "recovery-access" {
		t.Fatal("transient failure discarded unlocked session")
	}
	deadline := time.Now().Add(3 * time.Second)
	for !health() {
		if time.Now().After(deadline) {
			t.Fatal("listener did not recover with the original token and CA")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !m.Ready() || m.broker != b || m.Token() != "recovery-access" {
		t.Fatal("recovery changed unlocked identity")
	}
	if data, ok := b.Lookup("retained", 1); !ok || data["key"] != "retained" {
		t.Fatal("recovery lost keys")
	}
	cancel()
	<-done
}

func TestEncryptionBrokerFailureStopsChildrenBeforeClearing(t *testing.T) {
	root := bytes.Repeat([]byte{0x71}, 32)
	m := encryptionFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case agentapi.EncryptionUnlockPath:
			delegation(w, root)
		case agentapi.EncryptionKVPath:
			_ = json.NewEncoder(w).Encode(agentapi.EncryptionKVList{})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	s, _, _ := shutdownFixture(t, "")
	var once sync.Once
	stopped := make(chan struct{})
	m.stopEngines = func() {
		once.Do(func() {
			if m.snapshot().State != encryption.StateUnlocked || len(m.roots["entry"]) != 32 {
				t.Error("keys or unlocked state cleared before stopping children")
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			s.suspendEncryption(ctx)
			s.mu.Lock()
			for _, p := range s.children {
				if p.cmd != nil {
					t.Error("encryption stop returned with a running child")
				}
			}
			s.mu.Unlock()
			if err := s.action(t.Context(), "patroni", "start"); !errors.Is(err, errEncryptionLocked) {
				t.Error("encryption fence allowed a concurrent restart", err)
			}
			close(stopped)
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	m.cancel = cancel
	go m.run(ctx)
	defer m.close()
	awaitEncryption(t, m, encryption.StateUnlocked)
	// The still-bound listener forces every attempted replacement bind to fail.
	m.serveDone <- errors.New("listener failed")
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("broker failure did not stop children")
	}
	awaitEncryption(t, m, encryption.StateKMSUnreachable)
	if m.Ready() || len(m.roots) != 0 {
		t.Fatal("failed broker retained unlocked state after reaping children")
	}
}

type encryptionRecoveryEngine struct {
	*fakeEngine
	certificateOnly bool
}

func (e *encryptionRecoveryEngine) Apply(ctx context.Context, n *Node, c agentapi.MemberConfig) ([]string, error) {
	e.certificateOnly = c.CertificateReloadOnly
	if c.CertificateReloadOnly {
		return nil, nil
	}
	return e.fakeEngine.Apply(ctx, n, c)
}

func TestEncryptionBrokerFailureReappliesAfterUnlock(t *testing.T) {
	binary := buildFake(t)
	for _, tc := range []struct{ hold, recovery string }{
		{"none", "retry"}, {"stop", "retry"}, {"maintenance", "retry"},
		{"none", "newer"}, {"stop", "newer"}, {"maintenance", "newer"},
	} {
		t.Run(tc.hold+"/"+tc.recovery, func(t *testing.T) {
			hold := tc.hold
			a, c, e := fakeNode(t, binary)
			engine := &encryptionRecoveryEngine{fakeEngine: e}
			a.engine = engine
			root := bytes.Repeat([]byte{0x71}, 32)
			m := encryptionFixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case agentapi.EncryptionUnlockPath:
					delegation(w, root)
				case agentapi.EncryptionKVPath:
					_ = json.NewEncoder(w).Encode(agentapi.EncryptionKVList{})
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			m.cancel = cancel
			m.stopEngines = func() { a.suspendEncryptionEngines(m) }
			a.encryption, a.encryptionWake = m, make(chan struct{}, 1)
			m.wake = func() { a.encryptionWake <- struct{}{} }
			c.Encryption = &m.cfg
			if err := m.unlock(ctx); err != nil {
				t.Fatal(err)
			}
			defer m.clear()
			firstToken := m.Token()
			var renderedToken string
			e.onApply = func(*Node, agentapi.MemberConfig) error {
				renderedToken = m.Token()
				return nil
			}
			if _, err := a.apply(ctx, c); err != nil {
				t.Fatal(err)
			}
			firstPID := workerState(a).PID
			if firstPID == 0 || a.applyRetry != nil {
				t.Fatal("initial successful apply did not launch child")
			}
			if hold == "stop" {
				if err := (&Node{a: a}).Stop(ctx, "worker"); err != nil {
					t.Fatal(err)
				}
			}
			if hold == "maintenance" {
				c.Maintenance = true
				if _, err := a.apply(ctx, c); err != nil {
					t.Fatal(err)
				}
			}
			c.CertificateReloadOnly = true
			if tc.recovery == "retry" {
				a.retainApplyRetry(c, &RetryableApplyError{Err: errEncryptionLocked})
			}
			// Keep the listener bound so replacement binds fail repeatedly.
			m.serveDone <- errors.New("listener failed")
			if err := m.superviseBroker(ctx); !errors.Is(err, kms.ErrUnreachable) {
				t.Fatal("expected terminal broker failure", err)
			}
			m.stopEngines()
			m.clear()
			m.state(encryption.StateKMSUnreachable, "key service unavailable")
			if workerState(a).PID != 0 || a.applyRetry == nil {
				t.Fatal("terminal broker failure did not stop and retain accepted config")
			}
			if tc.recovery == "retry" && !a.applyRetry.CertificateReloadOnly {
				t.Fatal("suspension replaced the retained certificate-only retry")
			}
			// Simulate an intervening locked apply: it must not resurrect old
			// desired specs when the fence is eventually lifted.
			if _, err := a.apply(ctx, c); err == nil && hold == "none" {
				t.Fatal("locked apply unexpectedly started a child")
			}
			if err := m.unlock(ctx); err != nil {
				t.Fatal(err)
			}
			if err := a.sup.action(ctx, "worker", "start"); !errors.Is(err, errEncryptionLocked) {
				t.Fatal("unlock released launch fence before re-rendering", err)
			}
			if tc.recovery == "retry" {
				e.onApply = func(*Node, agentapi.MemberConfig) error {
					return &RetryableApplyError{Err: errors.New("engine not ready")}
				}
				if attempted, err := a.retryApply(ctx); !attempted || err == nil {
					t.Fatal("expected retryable recovery failure", attempted, err)
				}
				if engine.certificateOnly || a.applyRetry == nil || a.applyRetry.CertificateReloadOnly || !a.encryptionRecovery {
					t.Fatal("failed recovery did not retain full apply intent")
				}
				e.onApply = func(*Node, agentapi.MemberConfig) error {
					renderedToken = m.Token()
					return nil
				}
				if attempted, err := a.retryApply(ctx); !attempted || err != nil {
					t.Fatal("accepted config was not reapplied", attempted, err)
				}
			} else {
				c.ConfigVersion++
				if _, err := a.apply(ctx, c); err != nil {
					t.Fatal(err)
				}
			}
			if engine.certificateOnly || a.encryptionRecovery || a.applyRetry != nil {
				t.Fatal("recovery did not complete a full apply")
			}
			pid := workerState(a).PID
			if hold == "none" {
				if pid == 0 || pid == firstPID || renderedToken == firstToken || renderedToken != m.Token() {
					t.Fatal("recovery did not render new credentials and launch a new child")
				}
			} else if pid != 0 {
				t.Fatal("recovery released explicit stop or maintenance hold")
			}
			c.ConfigVersion++
			if _, err := a.apply(ctx, c); err != nil {
				t.Fatal(err)
			}
			if !engine.certificateOnly || workerState(a).PID != pid {
				t.Fatal("later certificate-only apply reconfigured or restarted the child")
			}
			m.stopEngines()
		})
	}
}

// A resolver-only config change, or a retry of the unchanged config, normally
// skips the native renderer when it carries resolver tombstones. While a
// post-unlock recovery apply is owed it must not: the suspended processes are
// only configured and started again by a full native apply.
func TestEncryptionRecoveryRunsNativeApplyForTombstoneOnlyChange(t *testing.T) {
	binary := buildFake(t)
	t.Setenv("KARAKORAM_RESOLVER_TOMBSTONES", "")
	for _, tc := range []struct {
		name     string
		retained bool
	}{{"newer-tombstone-only", false}, {"retained-retry", true}} {
		t.Run(tc.name, func(t *testing.T) {
			a, c, e := fakeNode(t, binary)
			engine := &encryptionRecoveryEngine{fakeEngine: e}
			a.engine = engine
			root := bytes.Repeat([]byte{0x71}, 32)
			m := encryptionFixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case agentapi.EncryptionUnlockPath:
					delegation(w, root)
				case agentapi.EncryptionKVPath:
					_ = json.NewEncoder(w).Encode(agentapi.EncryptionKVList{})
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			m.cancel = cancel
			m.stopEngines = func() { a.suspendEncryptionEngines(m) }
			a.encryption, a.encryptionWake = m, make(chan struct{}, 1)
			m.wake = func() { a.encryptionWake <- struct{}{} }
			c.Encryption, c.ConfigVersion = &m.cfg, 1
			if tc.retained {
				c.ResolutionTombstonesPresent = true
				c.ResolutionTombstones = []string{"retired"}
			}
			if err := m.unlock(ctx); err != nil {
				t.Fatal(err)
			}
			defer m.clear()
			var renderedToken string
			applies := 0
			e.onApply = func(*Node, agentapi.MemberConfig) error {
				applies++
				renderedToken = m.Token()
				return nil
			}
			if _, err := a.apply(ctx, c); err != nil {
				t.Fatal(err)
			}
			firstPID := workerState(a).PID
			if firstPID == 0 {
				t.Fatal("initial apply did not launch child")
			}
			m.serveDone <- errors.New("listener failed")
			if err := m.superviseBroker(ctx); !errors.Is(err, kms.ErrUnreachable) {
				t.Fatal("expected terminal broker failure", err)
			}
			m.stopEngines()
			m.clear()
			m.state(encryption.StateKMSUnreachable, "key service unavailable")
			if workerState(a).PID != 0 || !a.encryptionRecovery || a.applyRetry == nil {
				t.Fatal("broker failure did not suspend the child and owe a recovery apply")
			}
			if err := m.unlock(ctx); err != nil {
				t.Fatal(err)
			}
			before := applies
			if tc.retained {
				// The accepted config retained by suspension: same version,
				// unchanged non-empty resolver tombstones.
				if retry := a.applyRetry; retry.ConfigVersion != c.ConfigVersion || !retry.ResolutionTombstonesPresent || len(retry.ResolutionTombstones) != 1 || retry.ResolutionTombstones[0] != "retired" {
					t.Fatal("suspension did not retain the accepted config", a.applyRetry)
				}
				if attempted, err := a.retryApply(ctx); !attempted || err != nil {
					t.Fatal("retained config was not reapplied", attempted, err)
				}
			} else {
				next := c
				next.ConfigVersion++
				next.ResolutionTombstonesPresent = true
				next.ResolutionTombstones = []string{"retired"}
				if _, err := a.apply(ctx, next); err != nil {
					t.Fatal(err)
				}
			}
			if applies == before || engine.certificateOnly {
				t.Fatal("tombstone-carrying apply skipped the owed native recovery apply")
			}
			pid := workerState(a).PID
			if a.encryptionRecovery || a.applyRetry != nil || pid == 0 || pid == firstPID || renderedToken != m.Token() {
				t.Fatal("recovery did not render new credentials and start a new child", a.encryptionRecovery, pid, firstPID)
			}
			m.stopEngines()
		})
	}
}

// The MySQL half, TestKeyringBearerSessionLifetime, exercises the actual
// renderer and SST copies; this half exercises real agent unlock lifetimes.
func TestEncryptionBrokerBearerSessionLifetime(t *testing.T) {
	// Both custody modes return the same EncryptionUnlockResponse to unlock;
	// only the control plane's source of that delegation differs.
	for _, mode := range []string{encryption.ModeAutomatic, encryption.ModeManual} {
		for _, scenario := range []string{"clear", "reunlock", "restart"} {
			t.Run(mode+"/"+scenario, func(t *testing.T) {
				handler := func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case agentapi.EncryptionUnlockPath:
						delegation(w, bytes.Repeat([]byte{0x71}, 32))
					case agentapi.EncryptionKVPath:
						_ = json.NewEncoder(w).Encode(agentapi.EncryptionKVList{})
					default:
						t.Error("unexpected encryption request")
						w.WriteHeader(http.StatusBadRequest)
					}
				}
				dataDir := t.TempDir()
				m := encryptionFixture(t, handler)
				m.cfg.Mode = mode
				m.dir = filepath.Join(dataDir, encryption.BrokerDir)
				defer func() { m.clear() }()
				unlock := func() {
					t.Helper()
					if err := m.unlock(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				client := func() *http.Client {
					t.Helper()
					ca, err := os.ReadFile(m.CAFile())
					if err != nil {
						t.Fatal(err)
					}
					roots := x509.NewCertPool()
					if !roots.AppendCertsFromPEM(ca) {
						t.Fatal("invalid broker CA")
					}
					tr := &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}}
					t.Cleanup(tr.CloseIdleConnections)
					return &http.Client{Transport: tr, Timeout: time.Second}
				}
				request := func(c *http.Client, token string) (*http.Response, error) {
					req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, m.BrokerURL()+"/v1/auth/token/lookup-self", nil)
					if err != nil {
						t.Fatal(err)
					}
					req.Header.Set("X-Vault-Token", token)
					return c.Do(req)
				}
				status := func(c *http.Client, token string, want int) {
					t.Helper()
					response, err := request(c, token)
					if err != nil {
						t.Fatal(err)
					}
					defer response.Body.Close()
					if response.StatusCode != want {
						t.Fatalf("broker status = %d, want %d", response.StatusCode, want)
					}
				}
				unlock()
				raw, err := os.ReadFile(m.TokenFile())
				if err != nil {
					t.Fatal(err)
				}
				old := string(raw)
				oldClient := client()
				status(oldClient, old, http.StatusOK)
				if scenario == "restart" {
					// An abrupt agent exit drops the listener without running
					// clear: the old broker-token remains on the volume.
					previous := m
					if err := previous.broker.Close(); err != nil {
						t.Fatal(err)
					}
					defer previous.clear()
					retained, err := os.ReadFile(previous.TokenFile())
					if err != nil || string(retained) != old {
						t.Fatal("unclean restart did not preserve broker-token", err)
					}
					m = encryptionFixture(t, handler)
					m.cfg.Mode, m.dir = mode, previous.dir
					m.status.Session = "replacement-agent-session"
				} else {
					m.clear()
					if _, err := os.Stat(m.TokenFile()); !errors.Is(err, os.ErrNotExist) {
						t.Fatal("clear retained broker-token", err)
					}
				}
				// Session shutdown closes the listener, so the network result
				// is refused. TestClosedBrokerRejectsBearer covers handler 503.
				if response, err := request(oldClient, old); !errors.Is(err, syscall.ECONNREFUSED) {
					if response != nil {
						response.Body.Close()
					}
					t.Fatal("stopped broker did not refuse the connection", err)
				}
				if scenario == "clear" {
					return
				}
				unlock()
				raw, err = os.ReadFile(m.TokenFile())
				if err != nil {
					t.Fatal(err)
				}
				if string(raw) == old {
					t.Fatal("unlock reused previous bearer")
				}
				newClient := client()
				status(newClient, old, http.StatusForbidden)
				status(newClient, string(raw), http.StatusOK)
			})
		}
	}
}
