// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/api"
	"github.com/KarakoramDev/Karakoram/internal/auth"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/kms"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

type encryptionTestKeystore struct {
	behavior     string
	delegateHook func([]byte)
}

type encryptionDelegateHookKey struct{}

func (encryptionTestKeystore) Close() error { return nil }

var encryptionTestWrapKey = bytes.Repeat([]byte{19}, 32)

func (k encryptionTestKeystore) Identity(context.Context) (kms.KeyIdentity, error) {
	if k.behavior == "deleted-key" {
		return kms.KeyIdentity{}, fmt.Errorf("sensitive-upstream: %w", &kms.KeyNotFoundError{Name: "test/key"})
	}
	return kms.KeyIdentity{Name: "test/key", Version: 2, Rotatable: true}, nil
}
func (k encryptionTestKeystore) Wrap(_ context.Context, plain, aad []byte) ([]byte, error) {
	if k.behavior == "deleted-key" {
		// Transit refuses the implicit upsert of a deleted key as a denial.
		return nil, fmt.Errorf("sensitive-upstream: %w", kms.ErrDenied)
	}
	return encryption.SealRecord(encryptionTestWrapKey, plain, aad)
}
func (k encryptionTestKeystore) Unwrap(_ context.Context, wrapped, aad []byte) ([]byte, error) {
	if k.behavior == "mismatch" {
		return bytes.Repeat([]byte{9}, 32), nil
	}
	return encryption.OpenRecord(encryptionTestWrapKey, wrapped, aad)
}
func (k encryptionTestKeystore) Rewrap(ctx context.Context, wrapped, aad []byte) ([]byte, error) {
	return append([]byte(nil), wrapped...), nil
}
func (k encryptionTestKeystore) Delegate(_ context.Context, wrapped, aad []byte, ttl time.Duration) (kms.Delegation, error) {
	handle := []byte("test-one-shot-handle")
	if k.delegateHook != nil {
		k.delegateHook(handle)
	}
	return kms.Delegation{Handle: handle, ExpiresAt: time.Now().Add(ttl)}, nil
}
func init() {
	kms.Register(kms.Plugin{Type: "encryption-test", Description: "Encryption handler test plugin", Normalize: func(raw json.RawMessage) (json.RawMessage, error) {
		if !json.Valid(raw) {
			return nil, kms.ErrInvalidConfig
		}
		return raw, nil
	}, ValidateCredential: func(credential []byte) error {
		if len(credential) == 0 {
			return kms.ErrInvalidConfig
		}
		return nil
	}, Open: func(ctx context.Context, raw json.RawMessage, credential []byte) (kms.Keystore, error) {
		if string(credential) == "denied" {
			return nil, kms.ErrDenied
		}
		if string(credential) == "missing-key-input" {
			return nil, fmt.Errorf("sensitive-upstream: %w", &kms.KeyNotFoundError{Name: "test/key"})
		}
		if string(credential) == "deleted-key-input" {
			return encryptionTestKeystore{behavior: "deleted-key"}, nil
		}
		var cfg struct {
			Behavior string `json:"behavior"`
		}
		_ = json.Unmarshal(raw, &cfg)
		hook, _ := ctx.Value(encryptionDelegateHookKey{}).(func([]byte))
		return encryptionTestKeystore{behavior: cfg.Behavior, delegateHook: hook}, nil
	}, Redeem: func(context.Context, json.RawMessage, []byte, []byte) ([]byte, error) { return nil, kms.ErrUnsupported }})
}

type encryptionTestProvider struct{ fakeProvider }

func (*encryptionTestProvider) ValidateEncryption(spec domain.ClusterSpec) error {
	if spec.Version == "unsupported" {
		return engine.InvalidField("spec.encryption", domain.ReasonUnsupported, "encryption is unsupported for this version")
	}
	return nil
}
func (*encryptionTestProvider) DataMembers(c *domain.Cluster) []string {
	return []string{c.Name + "m0", c.Name + "m1"}
}
func (*encryptionTestProvider) SupportsEncryption(version string) bool {
	return version != "unsupported"
}
func newEncryptionServer(t *testing.T) (*Server, string) {
	t.Helper()
	s, _, token := testServer(t)
	var err error
	s.Registry, err = engine.NewRegistry(&encryptionTestProvider{})
	if err != nil {
		t.Fatal(err)
	}
	return s, token
}
func createTestKMS(t *testing.T, s *Server, credential, behavior string) {
	t.Helper()
	provider := domain.KMSProvider{Name: "test-kms", Type: "encryption-test", Config: json.RawMessage(fmt.Sprintf(`{"behavior":%q}`, behavior)), Credential: []byte(credential)}
	if err := s.Store.CreateKMSProvider(t.Context(), &provider); err != nil {
		t.Fatal(err)
	}
}
func TestKMSFailureResponse(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{fmt.Errorf("sensitive-upstream: %w", kms.ErrUnreachable), 424, agentapi.EncryptionErrKMSUnreachable},
		{fmt.Errorf("sensitive-upstream: %w", kms.ErrDenied), 424, agentapi.EncryptionErrKMSDenied},
		{fmt.Errorf("sensitive-upstream: %w", kms.ErrKeyNotFound), 424, "kms_error"},
		{kms.ErrKeyMismatch, 424, "kms_error"},
		{errors.New("sensitive-upstream"), 424, "kms_error"},
		{kms.ErrInvalidConfig, 400, "invalid_request"},
		{kms.ErrUnsupported, 400, "invalid_request"},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			w := httptest.NewRecorder()
			if err := kmsFailure("", tc.err).write(w); err != nil {
				t.Fatal(err)
			}
			var body api.Error
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || body.Code != tc.code || w.Header().Get("Content-Type") != "application/json" {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			if errors.Is(tc.err, kms.ErrKeyNotFound) && !strings.Contains(w.Body.String(), "key not found") {
				t.Fatal("missing key diagnostic absent")
			}
			if strings.Contains(w.Body.String(), "sensitive-upstream") {
				t.Fatal("raw KMS diagnostic escaped")
			}
		})
	}
}

func TestKMSAgentMissingKeyResponse(t *testing.T) {
	w := httptest.NewRecorder()
	if err := kmsAgentFailure(fmt.Errorf("sensitive-upstream: %w", kms.ErrKeyNotFound)).write(w); err != nil {
		t.Fatal(err)
	}
	var body api.Error
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusFailedDependency || body.Code != agentapi.EncryptionErrKMSKeyNotFound || strings.Contains(w.Body.String(), "sensitive-upstream") {
		t.Fatalf("private missing key response: %s", w.Body.String())
	}
}

func TestEncryptionCreateAdmission(t *testing.T) {
	cases := []struct {
		name, encryption, version, stored, behavior string
		unsupported                                 bool
		status                                      int
	}{
		{name: "automatic", encryption: `{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":true}`, stored: "allow", status: 201},
		{name: "manual", encryption: `{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}`, status: 201},
		{name: "acknowledgement", encryption: `{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":false}`, stored: "allow", status: 400},
		{name: "automatic credential", encryption: `{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":true}`, status: 400},
		{name: "manual credential", encryption: `{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true}`, stored: "allow", status: 400},
		{name: "invalid mode", encryption: `{"mode":"invalid","kms":"test-kms","acknowledgeDataLoss":true}`, stored: "allow", status: 400},
		{name: "unsupported engine", encryption: `{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":true}`, stored: "allow", unsupported: true, status: 400},
		{name: "unsupported version", encryption: `{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":true}`, version: "unsupported", stored: "allow", status: 400},
		{name: "escrow mismatch", encryption: `{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":true}`, stored: "allow", behavior: "mismatch", status: 424},
		{name: "KMS denied", encryption: `{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":true}`, stored: "denied", status: 424},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, token := newEncryptionServer(t)
			createTestKMS(t, s, tc.stored, tc.behavior)
			if tc.unsupported {
				s.Registry, _ = engine.NewRegistry(&fakeProvider{})
			}
			version := tc.version
			if version == "" {
				version = "8.0"
			}
			body := fmt.Sprintf(`{"name":"encrypted","spec":{"provider":"fake","version":%q,"encryption":%s}}`, version, tc.encryption)
			w := call(s, "POST", "/api/v1/clusters", body, token)
			if w.Code != tc.status {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
			if tc.status != 201 {
				if !errors.Is(err, store.ErrNotFound) {
					t.Fatalf("failed admission persisted cluster: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			e := c.Spec.Encryption
			if e == nil || len(e.UID) != 32 || e.AcknowledgedAt == nil || e.AcknowledgedBy == "" || len(e.Credential) != 0 {
				t.Fatalf("missing immutable acknowledgement: %+v", e)
			}
			keys, err := s.Store.ListKeyring(t.Context(), e.UID)
			if err != nil || len(keys) != 1 || len(keys[0].Wrapped) == 0 || len(keys[0].KCV) != 16 {
				t.Fatalf("keyring=%+v err=%v", keys, err)
			}
			if strings.Contains(w.Body.String(), "one-time-input") || strings.Contains(w.Body.String(), "wrapped") {
				t.Fatal("encryption material leaked")
			}
			if w := call(s, "PATCH", "/api/v1/clusters/encrypted", `{"spec":{"encryption":null}}`, token); w.Code != 400 {
				t.Fatal("encryption removal accepted", w.Code, w.Body.String())
			}
			if w := call(s, "PATCH", "/api/v1/clusters/encrypted", `{"spec":{"encryption":{"mode":"manual"}}}`, token); w.Code != 400 {
				t.Fatal("encryption mode change accepted", w.Code, w.Body.String())
			}
		})
	}
}
func internalEncryptionCall(s *Server, method, path, body, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	s.InternalHandler().ServeHTTP(w, r)
	return w
}
func TestEncryptionManualUnlockAndKV(t *testing.T) {
	s, token := newEncryptionServer(t)
	createTestKMS(t, s, "", "")
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, token); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range []string{"encryptedm0", "encryptedm1"} {
		c.Status.Members = append(c.Status.Members, domain.MemberStatus{Name: member, Agent: domain.AgentStatus{Healthy: true, LastSeen: time.Now(), Encryption: encryption.StateLocked, EncryptionSession: "process-session"}})
	}
	if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	for _, member := range []string{"encryptedm0", "encryptedm1", "auxiliary"} {
		if err := s.Store.SetAgentToken(t.Context(), &domain.AgentToken{Cluster: c.Name, Member: member, Token: member + "-test"}); err != nil {
			t.Fatal(err)
		}
	}
	unlock := fmt.Sprintf(`{"entries":[%q],"session":"process-session"}`, c.Spec.Encryption.UID+"-1")
	if w := internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, unlock, "wrong"); w.Code != 401 {
		t.Fatal("unauthenticated unlock", w.Code)
	}
	if w := internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, unlock, "auxiliary-test"); w.Code != 403 {
		t.Fatal("auxiliary got key", w.Code)
	}
	if w := internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, unlock, "encryptedm0-test"); w.Code != 423 {
		t.Fatal(w.Code, w.Body.String())
	}
	// A failed manual request diagnoses the key to the human; it does not
	// turn the agents' credential-free waiting polls into KMS health probes.
	missing := call(s, "POST", "/api/v1/clusters/encrypted/unlock", `{"credential":"missing-key-input"}`, token)
	if missing.Code != http.StatusFailedDependency || !strings.Contains(missing.Body.String(), `"code":"kms_error"`) || !strings.Contains(missing.Body.String(), "key not found: test/key (KMS provider test-kms)") || strings.Contains(missing.Body.String(), "sensitive-upstream") || strings.Contains(missing.Body.String(), "missing-key-input") {
		t.Fatalf("manual missing key response: %d %s", missing.Code, missing.Body.String())
	}
	s.encryptionState.Lock()
	s.polls = map[string]time.Time{}
	s.encryptionState.Unlock()
	if w := internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, unlock, "encryptedm0-test"); w.Code != http.StatusLocked {
		t.Fatalf("manual failed unlock must keep waiting for a human: %d %s", w.Code, w.Body.String())
	}
	if w := call(s, "POST", "/api/v1/clusters/encrypted/unlock", `{"credential":"one-time-input","ttlSeconds":600}`, token); w.Code != 200 || strings.Contains(w.Body.String(), "handle") {
		t.Fatal(w.Code, w.Body.String())
	}
	s.encryptionState.Lock()
	s.polls = map[string]time.Time{}
	s.encryptionState.Unlock()
	for _, member := range []string{"encryptedm0", "encryptedm1"} {
		w := internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, unlock, member+"-test")
		var reply agentapi.EncryptionUnlockResponse
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &reply) != nil || len(reply.Delegations) != 1 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	s.encryptionState.Lock()
	s.polls = map[string]time.Time{}
	s.encryptionState.Unlock()
	if w := internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, unlock, "encryptedm0-test"); w.Code != 423 {
		t.Fatal("delegation was not popped", w.Code)
	}
	if w := internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, unlock, "encryptedm0-test"); w.Code != 429 {
		t.Fatal("unlock was not rate limited", w.Code)
	}
	sealed := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{13}, 32))
	put := fmt.Sprintf(`{"mount":"karakoram","path":"test/key","version":1,"cas":0,"entry":%q,"sealed":%q}`, c.Spec.Encryption.UID+"-1", sealed)
	if w := internalEncryptionCall(s, "PUT", agentapi.EncryptionKVPath, put, "wrong"); w.Code != 401 {
		t.Fatal("unauthenticated put", w.Code)
	}
	if w := internalEncryptionCall(s, "PUT", agentapi.EncryptionKVPath, put, "encryptedm0-test"); w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := internalEncryptionCall(s, "PUT", agentapi.EncryptionKVPath, put, "encryptedm1-test"); w.Code != 409 {
		t.Fatal("CAS did not conflict", w.Code, w.Body.String())
	}
	if w := internalEncryptionCall(s, "POST", agentapi.EncryptionKVDeletePath, `{"mount":"karakoram","path":"test/key"}`, "encryptedm0-test"); w.Code != 204 {
		t.Fatal(w.Code, w.Body.String())
	}
	var listed agentapi.EncryptionKVList
	w := internalEncryptionCall(s, "GET", agentapi.EncryptionKVPath, "", "encryptedm1-test")
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &listed) != nil || len(listed.Records) != 1 || listed.Records[0].DeletedAt == nil {
		t.Fatal("tombstone was erased", w.Code, w.Body.String())
	}
	for _, name := range []string{"unlockCluster", "rotateClusterEncryption", "createKMSProvider", "updateKMSProvider", "deleteKMSProvider", "verifyKMSProvider"} {
		if api.OperationAgent[name].Exposed {
			t.Fatal("secret mutation exposed through MCP", name)
		}
	}
}
func TestKMSProviderCredentialSafeCRUDAndVerification(t *testing.T) {
	s, token := newEncryptionServer(t)
	body := `{"name":"test-kms","type":"encryption-test","config":{},"credential":"one-time-input"}`
	for _, req := range []struct {
		method, path, body string
		status             int
	}{
		{"POST", "/api/v1/kms-providers", body, 201},
		{"GET", "/api/v1/kms-providers/test-kms", "", 200},
		{"GET", "/api/v1/kms-providers", "", 200},
		{"POST", "/api/v1/kms-providers/test-kms/verify", `{}`, 200},
		{"PUT", "/api/v1/kms-providers/test-kms", `{"config":{},"description":"updated"}`, 200},
	} {
		w := call(s, req.method, req.path, req.body, token)
		if w.Code != req.status || strings.Contains(w.Body.String(), "one-time-input") {
			t.Fatal(req.method, w.Code, w.Body.String())
		}
	}
	p, err := s.Store.GetKMSProvider(t.Context(), "default", "test-kms")
	if err != nil || p.Key == nil || p.VerifiedAt == nil || !p.CredentialConfigured {
		t.Fatal("verification/credential lost", err)
	}
	if w := call(s, "DELETE", "/api/v1/kms-providers/test-kms", "", token); w.Code != 204 {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestEncryptionRestoreAdmission(t *testing.T) {
	for _, tc := range []struct {
		name                                       string
		sourceEncrypted, targetEncrypted, otherKMS bool
		backupType                                 string
		wantError                                  bool
	}{
		{name: "plaintext physical to encrypted", targetEncrypted: true, backupType: "physical", wantError: true},
		{name: "plaintext logical to encrypted", targetEncrypted: true, backupType: "logical"},
		{name: "encrypted to plaintext", sourceEncrypted: true, backupType: "physical", wantError: true},
		{name: "encrypted different KMS", sourceEncrypted: true, targetEncrypted: true, otherKMS: true, backupType: "physical", wantError: true},
		{name: "encrypted same KMS", sourceEncrypted: true, targetEncrypted: true, backupType: "physical"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := newEncryptionServer(t)
			createTestKMS(t, s, "allow", "")
			if tc.otherKMS {
				provider := domain.KMSProvider{Name: "other-kms", Type: "encryption-test", Config: json.RawMessage(`{}`), Credential: []byte("allow")}
				if err := s.Store.CreateKMSProvider(t.Context(), &provider); err != nil {
					t.Fatal(err)
				}
			}
			source := &domain.Cluster{Namespace: "default", Name: "source", Spec: domain.ClusterSpec{Provider: "fake"}}
			createCtx := t.Context()
			if tc.sourceEncrypted {
				kmsName := "test-kms"
				if tc.otherKMS {
					kmsName = "other-kms"
				}
				source.Spec.Encryption = &domain.EncryptionSpec{Mode: "automatic", KMS: kmsName, UID: "source-owner"}
				entry := domain.KeyringEntry{ID: "source-owner-1", Owner: "source-owner", ClusterUID: "source-owner", KMS: kmsName, Wrapped: []byte("wrapped"), KCV: "0011223344556677", CreatedAt: time.Now()}
				createCtx = store.WithEncryptionCreate(createCtx, []domain.KeyringEntry{entry}, "")
			}
			if err := s.Store.CreateCluster(createCtx, source); err != nil {
				t.Fatal(err)
			}
			backup := &domain.Backup{Name: "snapshot", Namespace: "default", Cluster: "source", Type: tc.backupType}
			if tc.sourceEncrypted {
				backup.EncryptionEntry = "source-owner-1"
			}
			if err := s.Store.CreateBackup(t.Context(), backup); err != nil {
				t.Fatal(err)
			}
			target := &domain.Cluster{Name: "target", Namespace: "default", Spec: domain.ClusterSpec{Provider: "fake", DataSource: &domain.DataSource{Namespace: "default", Cluster: "source", Backup: "snapshot"}}}
			if tc.targetEncrypted {
				target.Spec.Encryption = &domain.EncryptionSpec{Mode: "automatic", KMS: "test-kms", AcknowledgeDataLoss: true}
			}
			_, failure := s.encryptionAdmission(t.Context(), &encryptionTestProvider{}, target, false)
			if (failure != nil) != tc.wantError {
				t.Fatalf("failure=%+v", failure)
			}
		})
	}
}

// A restore into a new manual-mode cluster after the Transit key was deleted
// must name the missing key like unlock does, not report a generic denial
// from the encrypt call's implicit key upsert.
func TestEncryptionRestoreNamesMissingKMSKey(t *testing.T) {
	s, _ := newEncryptionServer(t)
	createTestKMS(t, s, "", "")
	source := &domain.Cluster{Namespace: "default", Name: "source", Spec: domain.ClusterSpec{Provider: "fake", Encryption: &domain.EncryptionSpec{Mode: "manual", KMS: "test-kms", UID: "source-owner"}}}
	entry := domain.KeyringEntry{ID: "source-owner-1", Owner: "source-owner", ClusterUID: "source-owner", KMS: "test-kms", Key: domain.KMSKeyIdentity{Name: "test/key", Version: 1}, Wrapped: []byte("wrapped"), KCV: "0011223344556677", CreatedAt: time.Now()}
	if err := s.Store.CreateCluster(store.WithEncryptionCreate(t.Context(), []domain.KeyringEntry{entry}, ""), source); err != nil {
		t.Fatal(err)
	}
	if err := s.Store.CreateBackup(t.Context(), &domain.Backup{Name: "snapshot", Namespace: "default", Cluster: "source", Type: "physical", EncryptionEntry: "source-owner-1"}); err != nil {
		t.Fatal(err)
	}
	target := &domain.Cluster{Name: "target", Namespace: "default", Spec: domain.ClusterSpec{Provider: "fake", DataSource: &domain.DataSource{Namespace: "default", Cluster: "source", Backup: "snapshot"},
		Encryption: &domain.EncryptionSpec{Mode: "manual", KMS: "test-kms", AcknowledgeDataLoss: true, Credential: []byte("deleted-key-input")}}}
	_, failure := s.encryptionAdmission(t.Context(), &encryptionTestProvider{}, target, false)
	if failure == nil {
		t.Fatal("restore admitted with a deleted KMS key")
	}
	w := httptest.NewRecorder()
	if err := failure.write(w); err != nil {
		t.Fatal(err)
	}
	var body api.Error
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusFailedDependency || body.Code != "kms_error" || body.Message != "Configured KMS key not found: test/key (KMS provider test-kms)" {
		t.Fatalf("restore missing key response: %d %s", w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "sensitive-upstream") || strings.Contains(w.Body.String(), "deleted-key-input") {
		t.Fatalf("restore response leaked: %s", w.Body.String())
	}
}

func TestEncryptionUnlockAuthorizationAndExpiry(t *testing.T) {
	s, admin := newEncryptionServer(t)
	createTestKMS(t, s, "", "")
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, admin); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
	if err != nil {
		t.Fatal(err)
	}
	c.Status.Members = []domain.MemberStatus{{Name: "encryptedm0", Agent: domain.AgentStatus{Healthy: true, LastSeen: time.Now(), Encryption: encryption.StateLocked, EncryptionSession: "operator-session"}}}
	if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	for _, role := range []string{"operator", "viewer"} {
		if _, err := s.Auth.CreateAccount(t.Context(), domain.Account{Name: role, Roles: []string{"role:" + role}}, "test-account-password"); err != nil {
			t.Fatal(err)
		}
		token, _, err := s.Auth.CreateToken(t.Context(), role, "encryption", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		w := call(s, "POST", "/api/v1/clusters/encrypted/unlock", `{"credential":"one-time-input"}`, token)
		want := 200
		if role == "viewer" {
			want = 403
		}
		if w.Code != want {
			t.Fatal(role, w.Code, w.Body.String())
		}
	}
	if w := call(s, "POST", "/api/v1/clusters/encrypted/unlock", `{"credential":"one-time-input","ttlSeconds":3601}`, admin); w.Code != 400 {
		t.Fatal("unbounded TTL", w.Code)
	}
	s.encryptionState.Lock()
	for key, ds := range s.pending {
		for i := range ds {
			ds[i].ExpiresAt = time.Now().Add(-time.Second)
		}
		s.pending[key] = ds
	}
	s.encryptionState.Unlock()
	s.expireDelegations()
	s.encryptionState.Lock()
	defer s.encryptionState.Unlock()
	if len(s.pending) != 0 {
		t.Fatal("expired delegations retained")
	}
}

func TestKMSProviderReferenceAndManualVerification(t *testing.T) {
	s, admin := newEncryptionServer(t)
	createTestKMS(t, s, "", "")
	if w := call(s, "POST", "/api/v1/kms-providers/test-kms/verify", `{}`, admin); w.Code != 400 {
		t.Fatal("manual verification did not require credential", w.Code)
	}
	if w := call(s, "POST", "/api/v1/kms-providers/test-kms/verify", `{"credential":"denied"}`, admin); w.Code != 424 {
		t.Fatal(w.Code, w.Body.String())
	}
	provider, err := s.Store.GetKMSProvider(t.Context(), "default", "test-kms")
	if err != nil || provider.VerifyError == "" || strings.Contains(provider.VerifyError, "denied\"") {
		t.Fatal("verification failure not recorded safely", err)
	}
	if w := call(s, "POST", "/api/v1/kms-providers/test-kms/verify", `{"credential":"one-time-input"}`, admin); w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, admin); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := call(s, "DELETE", "/api/v1/kms-providers/test-kms", "", admin); w.Code != 409 {
		t.Fatal("referenced KMS deleted", w.Code, w.Body.String())
	}
	if w := call(s, "PUT", "/api/v1/kms-providers/test-kms", `{"config":{"behavior":"changed"}}`, admin); w.Code != 409 {
		t.Fatal("referenced KMS configuration changed", w.Code, w.Body.String())
	}
}

func TestEncryptionRotateKeepsCredentialOutOfDurableOperation(t *testing.T) {
	s, admin := newEncryptionServer(t)
	createTestKMS(t, s, "", "")
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, admin); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	path := "/api/v1/clusters/encrypted/encryption/rotate"
	if w := call(s, "POST", path, `{}`, admin); w.Code != 400 {
		t.Fatal("manual rotation did not require credential", w.Code)
	}
	w := call(s, "POST", path, `{"credential":"rotation-one-time-input"}`, admin)
	if w.Code != 202 || strings.Contains(w.Body.String(), "rotation-one-time-input") {
		t.Fatal(w.Code, w.Body.String())
	}
	var accepted api.Operation
	if err := json.Unmarshal(w.Body.Bytes(), &accepted); err != nil {
		t.Fatal(err)
	}
	op, err := s.Store.GetOperation(t.Context(), accepted.Id)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(op)
	if err != nil {
		t.Fatal(err)
	}
	if op.Kind != encryptionRotateOperation || bytes.Contains(raw, []byte("rotation-one-time-input")) {
		t.Fatal("credential persisted in rotation operation")
	}
	credential := engine.TakeEncryptionRotationCredential(op.ID)
	defer encryption.Zero(credential)
	if string(credential) != "rotation-one-time-input" {
		t.Fatal("manual attempt lost its memory-only credential")
	}
	if len(engine.TakeEncryptionRotationCredential(op.ID)) != 0 {
		t.Fatal("manual credential was reusable")
	}
}

func TestEncryptionAutomaticUnlockUsesStoredCredential(t *testing.T) {
	s, admin := newEncryptionServer(t)
	createTestKMS(t, s, "allow", "")
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":true}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, admin); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Store.SetAgentToken(t.Context(), &domain.AgentToken{Cluster: c.Name, Member: "encryptedm0", Token: "automatic-member-test"}); err != nil {
		t.Fatal(err)
	}
	request := fmt.Sprintf(`{"entries":[%q]}`, c.Spec.Encryption.UID+"-1")
	w := internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, request, "automatic-member-test")
	var unlocked agentapi.EncryptionUnlockResponse
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &unlocked) != nil || len(unlocked.Delegations) != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	provider, err := s.Store.GetKMSProvider(t.Context(), "default", "test-kms")
	if err != nil {
		t.Fatal(err)
	}
	provider.Credential = []byte("denied")
	if err := s.Store.UpdateKMSProvider(t.Context(), provider); err != nil {
		t.Fatal(err)
	}
	s.encryptionState.Lock()
	s.polls = map[string]time.Time{}
	s.encryptionState.Unlock()
	w = internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, request, "automatic-member-test")
	if w.Code != 424 || !strings.Contains(w.Body.String(), agentapi.EncryptionErrKMSDenied) {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestEncryptionMutationReplays(t *testing.T) {
	s, token := newEncryptionServer(t)
	create := `{"name":"test-kms","type":"encryption-test","config":{},"credential":"first-input"}`
	first := idempotentCall(s, "POST", "/api/v1/kms-providers", create, token, "kms-create")
	second := idempotentCall(s, "POST", "/api/v1/kms-providers", strings.ReplaceAll(create, "first-input", "replacement-input"), token, "kms-create")
	assertReplay(t, first, second, 201)
	for _, request := range []struct{ method, path, body string }{
		{"PUT", "/api/v1/kms-providers/test-kms", `{"config":{},"credential":"first-input"}`},
		{"POST", "/api/v1/kms-providers/test-kms/verify", `{"credential":"first-input"}`},
	} {
		first := idempotentCall(s, request.method, request.path, request.body, token, "kms-mutation")
		second := idempotentCall(s, request.method, request.path, strings.ReplaceAll(request.body, "first-input", "replacement-input"), token, "kms-mutation")
		assertReplay(t, first, second, 200)
	}
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, token); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
	if err != nil {
		t.Fatal(err)
	}
	c.Status.Members = []domain.MemberStatus{
		{Name: "encryptedm0", Agent: domain.AgentStatus{Healthy: true, LastSeen: time.Now(), Encryption: "Locked", EncryptionSession: "old-session"}},
		{Name: "encryptedm1", Agent: domain.AgentStatus{Healthy: true, LastSeen: time.Now(), Encryption: "Unlocked", EncryptionSession: "other-session"}},
	}
	if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/clusters/encrypted/unlock"
	first = idempotentCall(s, "POST", path, `{"credential":"first-input"}`, token, "unlock")
	key := encryptionMemberKey(c.Spec.Encryption.UID, "encryptedm0")
	s.encryptionState.Lock()
	if len(s.pending) != 1 || len(s.pending[key]) != 1 || s.sessions[key] != "old-session" {
		t.Fatal("unlock did not select only locked session")
	}
	s.encryptionState.Unlock()
	if err := s.Store.SetAgentToken(t.Context(), &domain.AgentToken{Cluster: c.Name, Member: "encryptedm0", Token: "session-member"}); err != nil {
		t.Fatal(err)
	}
	req := fmt.Sprintf(`{"entries":[%q],"session":"new-session"}`, c.Spec.Encryption.UID+"-1")
	if w := internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, req, "session-member"); w.Code != 423 {
		t.Fatal("restart consumed old delegation", w.Code)
	}
	s.encryptionState.Lock()
	for _, d := range s.pending[key] {
		encryption.Zero(d.Handle)
	}
	delete(s.pending, key)
	s.encryptionState.Unlock()
	second = idempotentCall(s, "POST", path, `{"credential":"replacement-input"}`, token, "unlock")
	assertReplay(t, first, second, 200)
	s.encryptionState.Lock()
	if len(s.pending) != 0 {
		t.Fatal("replay minted delegations")
	}
	s.encryptionState.Unlock()
	if strings.Contains(first.Body.String(), "handle") || strings.Contains(first.Body.String(), "input") {
		t.Fatal("secret response")
	}
	rotate := "/api/v1/clusters/encrypted/encryption/rotate"
	first = idempotentCall(s, "POST", rotate, `{"credential":"first-input"}`, token, "rotate")
	second = idempotentCall(s, "POST", rotate, `{"credential":"replacement-input"}`, token, "rotate")
	assertReplay(t, first, second, 202)
}

func TestEncryptionMCPCreateAdmission(t *testing.T) {
	s, _ := newEncryptionServer(t)
	for _, dry := range []bool{false, true} {
		c := &domain.Cluster{Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{}}}
		_, failure := s.encryptionAdmission(auth.WithMCPTraffic(t.Context()), &encryptionTestProvider{}, c, dry)
		if failure == nil || failure.status != 403 {
			t.Fatal("MCP encrypted create accepted")
		}
		c.Spec.Encryption = nil
		_, failure = s.encryptionAdmission(auth.WithMCPTraffic(t.Context()), &encryptionTestProvider{}, c, dry)
		if failure != nil {
			t.Fatal("plaintext MCP create changed")
		}
	}
}

func TestPendingDelegationsRescheduleAndZero(t *testing.T) {
	s, _ := newEncryptionServer(t)
	a, b := []byte("first-handle"), []byte("later-handle")
	now := time.Now()
	s.pending["first"] = []agentapi.EncryptionDelegation{{Handle: a, ExpiresAt: now.Add(20 * time.Millisecond)}}
	s.pending["later"] = []agentapi.EncryptionDelegation{{Handle: b, ExpiresAt: now.Add(60 * time.Millisecond)}}
	s.expireDelegations()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		s.encryptionState.Lock()
		done := len(s.pending) == 0
		s.encryptionState.Unlock()
		if done {
			if !bytes.Equal(a, make([]byte, len(a))) || !bytes.Equal(b, make([]byte, len(b))) {
				t.Fatal("expired handles not zeroed")
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("later pending group did not expire")
}

func TestEncryptionIdempotencyNamespaces(t *testing.T) {
	s, token := namespaceTestServer(t)
	s.Registry, _ = engine.NewRegistry(&encryptionTestProvider{})
	if w := call(s, "POST", "/api/v1/namespaces", `{"name":"testing","projectId":"proj-test","token":"synthetic-token"}`, token); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, ns := range []string{"default", "testing"} {
		path := "/api/v1/kms-providers?namespace=" + ns
		body := `{"name":"test-kms","type":"encryption-test","config":{},"credential":"one-time-input"}`
		first := idempotentCall(s, "POST", path, body, token, "shared-create")
		if first.Code != 201 || first.Header().Get("Idempotent-Replayed") != "" {
			t.Fatal("namespace create collided", ns, first.Code, first.Body.String())
		}
		assertReplay(t, first, idempotentCall(s, "POST", path, body, token, "shared-create"), 201)
		for _, request := range []struct{ method, path, body string }{
			{"PUT", "/api/v1/kms-providers/test-kms?namespace=" + ns, `{"config":{},"credential":"one-time-input"}`},
			{"POST", "/api/v1/kms-providers/test-kms/verify?namespace=" + ns, `{"credential":"one-time-input"}`},
		} {
			first := idempotentCall(s, request.method, request.path, request.body, token, "shared-mutation")
			if first.Header().Get("Idempotent-Replayed") != "" {
				t.Fatal("namespace replay collided")
			}
			assertReplay(t, first, idempotentCall(s, request.method, request.path, request.body, token, "shared-mutation"), 200)
		}
		clusterBody := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":true}}}`
		if w := call(s, "POST", "/api/v1/clusters?namespace="+ns, clusterBody, token); w.Code != 201 {
			t.Fatal(w.Code, w.Body.String())
		}
		c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Namespace: ns, Name: "encrypted"})
		if err != nil {
			t.Fatal(err)
		}
		c.Status.Members = []domain.MemberStatus{{Name: "encryptedm0", Agent: domain.AgentStatus{Healthy: true, LastSeen: time.Now(), Encryption: encryption.StateLocked, EncryptionSession: ns + "-session"}}}
		if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
			t.Fatal(err)
		}
		for _, suffix := range []string{"/unlock", "/encryption/rotate"} {
			path := "/api/v1/clusters/encrypted" + suffix + "?namespace=" + ns
			body := `{"credential":"one-time-input"}`
			first := idempotentCall(s, "POST", path, body, token, "shared-cluster-mutation")
			if first.Header().Get("Idempotent-Replayed") != "" {
				t.Fatal("cluster namespace replay collided")
			}
			status := 200
			if suffix != "/unlock" {
				status = 202
			}
			assertReplay(t, first, idempotentCall(s, "POST", path, body, token, "shared-cluster-mutation"), status)
		}
	}
	for _, id := range []string{"createKMSProvider", "updateKMSProvider", "verifyKMSProvider", "unlockCluster", "rotateClusterEncryption"} {
		if !idempotencyCovered(id) || !idempotencyNamespaceScoped(id) {
			t.Fatal("mutation is not namespace scoped", id)
		}
	}
}

func TestKMSProviderUsedByLiveAndRetained(t *testing.T) {
	s, token := newEncryptionServer(t)
	createTestKMS(t, s, "allow", "")
	provider, err := s.Store.GetKMSProvider(t.Context(), "default", "test-kms")
	if err != nil || provider.UsedBy == nil || len(provider.UsedBy) != 0 {
		t.Fatal("unused references must be []", err)
	}
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":true}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, token); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	if err := s.Store.PutKeyringEntry(t.Context(), "default", &domain.KeyringEntry{ID: "retained-1", Owner: "retained", ClusterUID: "retained", KMS: "test-kms", Wrapped: []byte("wrapped")}); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/api/v1/kms-providers/test-kms", "/api/v1/kms-providers"} {
		w := call(s, "GET", path, "", token)
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"encrypted"`) || !strings.Contains(w.Body.String(), `"retained-keyring:retained"`) {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}

func TestExistingTargetEncryptionRestoreAdmission(t *testing.T) {
	s, _ := newEncryptionServer(t)
	createTestKMS(t, s, "allow", "")
	entry := domain.KeyringEntry{ID: "source-1", Owner: "source", ClusterUID: "source", KMS: "test-kms", Wrapped: []byte("wrapped")}
	if err := s.Store.PutKeyringEntry(t.Context(), "default", &entry); err != nil {
		t.Fatal(err)
	}
	source := &domain.Cluster{Name: "source", Namespace: "default", Spec: domain.ClusterSpec{Provider: "fake", Encryption: &domain.EncryptionSpec{UID: "source", KMS: "test-kms"}}}
	if err := s.Store.CreateCluster(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	completed := time.Now().UTC()
	backup := &domain.Backup{Name: "backup", Namespace: "default", Cluster: "source", EncryptionEntry: entry.ID, Type: "physical", CompletedAt: &completed}
	if err := s.Store.CreateBackup(t.Context(), backup); err != nil {
		t.Fatal(err)
	}
	record := agentapi.EncryptionKVRecord{Mount: encryption.BrokerMount, Path: "key", Version: 1, Entry: entry.ID, Sealed: []byte("ciphertext"), CreatedAt: completed.Add(-time.Second)}
	if err := s.Store.PutEncryptionKV(t.Context(), "source", record, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Store.DeleteEncryptionKV(t.Context(), "source", record.Mount, record.Path, nil); err != nil {
		t.Fatal(err)
	}
	target := &domain.Cluster{Name: "target", Namespace: "default", Spec: domain.ClusterSpec{Encryption: &domain.EncryptionSpec{UID: "target", KMS: "test-kms"}}}
	if s.encryptionRestoreAdmission(t.Context(), target, source.Ref(), backup.Name) == nil {
		t.Fatal("missing import accepted")
	}
	if err := s.Store.ImportEncryption(t.Context(), "target", "source"); err != nil {
		t.Fatal(err)
	}
	if failure := s.encryptionRestoreAdmission(t.Context(), target, source.Ref(), backup.Name); failure != nil {
		t.Fatal(failure)
	}
	// Source engine-key rotation and unrelated keyring imports after this backup
	// must not invalidate the target's already-complete restore catalogue.
	record.Version = 2
	record.CreatedAt = completed.Add(time.Second)
	record.Sealed = []byte("rotated-ciphertext")
	if err := s.Store.PutEncryptionKV(t.Context(), "source", record, nil); err != nil {
		t.Fatal(err)
	}
	later := domain.KeyringEntry{ID: "later-1", Owner: "source", ClusterUID: "later", KMS: "test-kms", Wrapped: []byte("later-wrapped"), CreatedAt: completed.Add(time.Second)}
	if err := s.Store.PutKeyringEntry(t.Context(), "default", &later); err != nil {
		t.Fatal(err)
	}
	if failure := s.encryptionRestoreAdmission(t.Context(), target, source.Ref(), backup.Name); failure != nil {
		t.Fatal("source rotation invalidated an old restore", failure)
	}
	target.Spec.Encryption.KMS = "other-kms"
	if s.encryptionRestoreAdmission(t.Context(), target, source.Ref(), backup.Name) == nil {
		t.Fatal("different KMS accepted")
	}
	target.Spec.Encryption = nil
	if s.encryptionRestoreAdmission(t.Context(), target, source.Ref(), backup.Name) == nil {
		t.Fatal("plaintext target accepted")
	}
	paths, err := s.Store.ListEncryptionKVPaths(t.Context(), "target", encryption.BrokerMount)
	if err != nil || len(paths) != 1 || paths[0] != "key" {
		t.Fatal("catalogue omitted imported tombstone", paths, err)
	}
}

func TestEncryptionCatalogueMemberAuthorization(t *testing.T) {
	s, token := newEncryptionServer(t)
	createTestKMS(t, s, "allow", "")
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"automatic","kms":"test-kms","acknowledgeDataLoss":true}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, token); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range []string{"encryptedm0", "auxiliary"} {
		if err := s.Store.SetAgentToken(t.Context(), &domain.AgentToken{Cluster: c.Name, Member: member, Token: member + "-catalogue"}); err != nil {
			t.Fatal(err)
		}
	}
	record := agentapi.EncryptionKVRecord{Mount: encryption.BrokerMount, Path: "retained/key", Version: 1, Entry: c.Spec.Encryption.UID + "-1", Sealed: []byte("ciphertext")}
	if err := s.Store.PutEncryptionKV(t.Context(), c.Spec.Encryption.UID, record, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Store.DeleteEncryptionKV(t.Context(), c.Spec.Encryption.UID, record.Mount, record.Path, nil); err != nil {
		t.Fatal(err)
	}
	path := agentapi.EncryptionKVPathsPath + "?mount=" + encryption.BrokerMount
	for _, tc := range []struct {
		token  string
		status int
	}{{"wrong", 401}, {"auxiliary-catalogue", 403}, {"encryptedm0-catalogue", 200}} {
		w := internalEncryptionCall(s, "GET", path, "", tc.token)
		if w.Code != tc.status {
			t.Fatal(w.Code, w.Body.String())
		}
		if tc.status == 200 && !strings.Contains(w.Body.String(), `"retained/key"`) {
			t.Fatal("tombstoned key missing from catalogue")
		}
	}
	if w := internalEncryptionCall(s, "GET", agentapi.EncryptionKVPathsPath+"?mount=other", "", "encryptedm0-catalogue"); w.Code != 400 {
		t.Fatal("invalid mount accepted")
	}
}

func TestConcurrentUnlockCannotReplaceNewSession(t *testing.T) {
	s, token := newEncryptionServer(t)
	createTestKMS(t, s, "", "")
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, token); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
	if err != nil {
		t.Fatal(err)
	}
	c.Status.Members = []domain.MemberStatus{{Name: "encryptedm0", Agent: domain.AgentStatus{Healthy: true, LastSeen: time.Now(), Encryption: encryption.StateLocked, EncryptionSession: "old-session"}}}
	if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	started, resume := make(chan []byte, 1), make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(resume)
		}
	}()
	ctx := context.WithValue(t.Context(), encryptionDelegateHookKey{}, func(handle []byte) { started <- handle; <-resume })
	oldDone := make(chan response, 1)
	go func() {
		oldDone <- s.clusterEncryption(ctx, "UnlockCluster", input{Cluster: c.Name, Body: &api.ClusterUnlockRequest{Credential: ptr("one-time-input")}})
	}()
	var oldHandle []byte
	select {
	case oldHandle = <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("old unlock did not reach delegation")
	}
	c.Status.Members[0].Agent.EncryptionSession = "new-session"
	c.Status.Members[0].Agent.LastSeen = time.Now()
	if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	if w := call(s, "POST", "/api/v1/clusters/encrypted/unlock", `{"credential":"one-time-input"}`, token); w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	close(resume)
	released = true
	select {
	case result := <-oldDone:
		if result.status != 409 {
			t.Fatal("obsolete unlock succeeded", result.status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("old unlock did not finish")
	}
	key := encryptionMemberKey(c.Spec.Encryption.UID, "encryptedm0")
	s.encryptionState.Lock()
	defer s.encryptionState.Unlock()
	if s.sessions[key] != "new-session" || len(s.pending[key]) != 1 {
		t.Fatal("old unlock replaced newer-session authorization")
	}
	if !bytes.Equal(oldHandle, make([]byte, len(oldHandle))) {
		t.Fatal("obsolete handles were not zeroed")
	}
}

func TestUnlockWithoutEligibleMembersConflicts(t *testing.T) {
	s, token := newEncryptionServer(t)
	createTestKMS(t, s, "", "")
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, token); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"Unknown", "", encryption.StateUnlocked, encryption.StateUnlocking, encryption.StateKeyMismatch, encryption.StateKMSUnreachable, "untrusted-confidential-state", encryption.StateLocked} {
		c.Status.Members = []domain.MemberStatus{{Name: "encryptedm0", Agent: domain.AgentStatus{Healthy: true, LastSeen: time.Now(), Encryption: state, EncryptionSession: "process-session"}}}
		if state == encryption.StateLocked {
			c.Status.Members[0].Agent.LastSeen = time.Now().Add(-2 * engine.ReadinessMaxAge)
		}
		if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
			t.Fatal(err)
		}
		w := call(s, "POST", "/api/v1/clusters/encrypted/unlock", `{"credential":"one-time-input"}`, token)
		if w.Code != 409 || !strings.Contains(w.Body.String(), `"encryptedm0"`) || !strings.Contains(w.Body.String(), `"encryptedm1"`) || strings.Contains(w.Body.String(), "confidential") || strings.Contains(w.Body.String(), "one-time-input") {
			t.Fatal("missing safe per-member eligibility reasons", w.Code, w.Body.String())
		}
	}
	c.Status.Members[0].Agent = domain.AgentStatus{Healthy: true, LastSeen: time.Now(), Encryption: encryption.StateLocked, EncryptionSession: "process-session"}
	if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	w := call(s, "POST", "/api/v1/clusters/encrypted/unlock", `{"credential":"one-time-input"}`, token)
	var reply struct {
		Members []string `json:"members"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &reply) != nil || len(reply.Members) != 1 || reply.Members[0] != "encryptedm0" {
		t.Fatal("partial unlock did not list only authorized members", w.Code, w.Body.String())
	}
}

func TestCloseStopsDelegationCleanup(t *testing.T) {
	s, _ := newEncryptionServer(t)
	handle := []byte("pending-handle")
	s.pending["member"] = []agentapi.EncryptionDelegation{{Handle: handle, ExpiresAt: time.Now().Add(time.Hour)}}
	s.sessions["member"] = "session"
	s.expireDelegations()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s.expireDelegations()
	s.encryptionState.Lock()
	defer s.encryptionState.Unlock()
	if s.cleanupTimer != nil || len(s.sessions) != 0 || len(s.pending) != 0 || !bytes.Equal(handle, make([]byte, len(handle))) {
		t.Fatal("shutdown retained timer, sessions or handles")
	}
}

func TestEncryptionRequiresProviderDataMembers(t *testing.T) {
	s, token := newEncryptionServer(t)
	createTestKMS(t, s, "", "")
	body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}}}`
	if w := call(s, "POST", "/api/v1/clusters", body, token); w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
	if err != nil {
		t.Fatal(err)
	}
	c.Status.Members = []domain.MemberStatus{{Name: "encryptedm0", Agent: domain.AgentStatus{Healthy: true, LastSeen: time.Now(), Encryption: encryption.StateLocked, EncryptionSession: "process-session"}}}
	if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	s.Registry, err = engine.NewRegistry(&fakeProvider{})
	if err != nil {
		t.Fatal(err)
	}
	if members := encryptionDataMembers(&fakeProvider{}, c); len(members) != 0 {
		t.Fatal("status authorized data members", members)
	}
	if w := call(s, "POST", "/api/v1/clusters/encrypted/unlock", `{"credential":"one-time-input"}`, token); w.Code != 409 {
		t.Fatal("provider without data members authorized unlock", w.Code, w.Body.String())
	}
	if err := s.Store.SetAgentToken(t.Context(), &domain.AgentToken{Cluster: c.Name, Member: "encryptedm0", Token: "member-test"}); err != nil {
		t.Fatal(err)
	}
	for _, route := range [][2]string{
		{"POST", agentapi.EncryptionUnlockPath},
		{"GET", agentapi.EncryptionKVPathsPath},
		{"GET", agentapi.EncryptionKVPath},
		{"PUT", agentapi.EncryptionKVPath},
		{"POST", agentapi.EncryptionKVDeletePath},
	} {
		if w := internalEncryptionCall(s, route[0], route[1], "{}", "member-test"); w.Code != 403 {
			t.Fatal("status authorized encryption access", route, w.Code, w.Body.String())
		}
	}
}

func TestManualDelegationRequiresPersistedSession(t *testing.T) {
	for _, tc := range []struct {
		name, persisted, pending, requested string
		status                              int
		drop                                bool
	}{
		{"old process", "new-session", "old-session", "old-session", 423, true},
		{"new process", "new-session", "old-session", "new-session", 423, true},
		{"missing persisted session", "", "old-session", "old-session", 423, true},
		{"current process", "new-session", "new-session", "new-session", 200, true},
		{"old poll preserves current grant", "new-session", "new-session", "old-session", 423, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, token := newEncryptionServer(t)
			createTestKMS(t, s, "", "")
			body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}}}`
			if w := call(s, "POST", "/api/v1/clusters", body, token); w.Code != 201 {
				t.Fatal(w.Code, w.Body.String())
			}
			c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
			if err != nil {
				t.Fatal(err)
			}
			c.Status.Members = []domain.MemberStatus{{Name: "encryptedm0", Agent: domain.AgentStatus{Encryption: encryption.StateLocked, EncryptionSession: tc.persisted}}}
			if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
				t.Fatal(err)
			}
			if err := s.Store.SetAgentToken(t.Context(), &domain.AgentToken{Cluster: c.Name, Member: "encryptedm0", Token: "member-test"}); err != nil {
				t.Fatal(err)
			}
			key := encryptionMemberKey(c.Spec.Encryption.UID, "encryptedm0")
			handle := []byte("pending-handle")
			s.encryptionState.Lock()
			s.pending[key] = []agentapi.EncryptionDelegation{{Entry: c.Spec.Encryption.UID + "-1", Handle: handle, ExpiresAt: time.Now().Add(time.Minute)}}
			s.sessions[key] = tc.pending
			s.encryptionState.Unlock()
			unlock := fmt.Sprintf(`{"entries":[%q],"session":%q}`, c.Spec.Encryption.UID+"-1", tc.requested)
			w := internalEncryptionCall(s, "POST", agentapi.EncryptionUnlockPath, unlock, "member-test")
			if w.Code != tc.status || tc.status == 423 && strings.Contains(w.Body.String(), "pending-handle") {
				t.Fatal(w.Code, w.Body.String())
			}
			s.encryptionState.Lock()
			defer s.encryptionState.Unlock()
			_, pending := s.pending[key]
			_, session := s.sessions[key]
			zeroed := bytes.Equal(handle, make([]byte, len(handle)))
			if pending == tc.drop || session == tc.drop || zeroed != tc.drop {
				t.Fatal("delegation lifetime did not follow persisted session", pending, session, zeroed)
			}
		})
	}
}

func TestUnlockConflictDetailsRequireClusterRead(t *testing.T) {
	for _, duringDelegation := range []bool{false, true} {
		for _, read := range []bool{false, true} {
			t.Run(fmt.Sprintf("delegating=%t/read=%t", duringDelegation, read), func(t *testing.T) {
				s, admin := newEncryptionServer(t)
				createTestKMS(t, s, "", "")
				body := `{"name":"encrypted","spec":{"provider":"fake","encryption":{"mode":"manual","kms":"test-kms","acknowledgeDataLoss":true,"credential":"one-time-input"}}}`
				if w := call(s, "POST", "/api/v1/clusters", body, admin); w.Code != 201 {
					t.Fatal(w.Code, w.Body.String())
				}
				c, err := s.Store.GetCluster(t.Context(), domain.ClusterRef{Name: "encrypted"})
				if err != nil {
					t.Fatal(err)
				}
				c.Status.Members = []domain.MemberStatus{{Name: "encryptedm0", Agent: domain.AgentStatus{Healthy: true, LastSeen: time.Now(), Encryption: encryption.StateUnlocked, EncryptionSession: "old-session"}}}
				if duringDelegation {
					c.Status.Members[0].Agent.Encryption = encryption.StateLocked
				}
				if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
					t.Fatal(err)
				}
				permissions := []string{"clusters:unlock"}
				if read {
					permissions = append(permissions, "clusters:read")
				}
				token := restrictedAdmin(t, s, &domain.TokenRestrictions{Permissions: permissions})
				r := httptest.NewRequest("POST", "/api/v1/clusters/encrypted/unlock", strings.NewReader(`{"credential":"one-time-input"}`))
				r.Header.Set("Content-Type", "application/json")
				r.Header.Set("Authorization", "Bearer "+token)
				if duringDelegation {
					r = r.WithContext(context.WithValue(r.Context(), encryptionDelegateHookKey{}, func([]byte) {
						c.Status.Members[0].Agent.EncryptionSession = "new-session"
						if err := s.Store.UpdateClusterState(t.Context(), c); err != nil {
							t.Fatal(err)
						}
					}))
				}
				w := httptest.NewRecorder()
				testHandler(s).ServeHTTP(w, r)
				var result api.Error
				if w.Code != 409 || json.Unmarshal(w.Body.Bytes(), &result) != nil {
					t.Fatal(w.Code, w.Body.String())
				}
				if (result.Details != nil) != read || strings.Contains(w.Body.String(), "encryptedm0") != read {
					t.Fatal("conflict details did not respect cluster read permission", w.Body.String())
				}
			})
		}
	}
}
