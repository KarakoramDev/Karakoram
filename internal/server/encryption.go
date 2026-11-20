// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/api"
	"github.com/KarakoramDev/Karakoram/internal/auth"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/kms"
	"github.com/KarakoramDev/Karakoram/internal/secrets"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

const encryptionRotateOperation = "encryption-rotate"

type encryptionState struct {
	sync.Mutex
	pending         map[string][]agentapi.EncryptionDelegation
	polls           map[string]time.Time
	sessions        map[string]string
	nextPollCleanup time.Time
	cleanupTimer    *time.Timer
	closed          bool
}

func newEncryptionState() *encryptionState {
	return &encryptionState{pending: make(map[string][]agentapi.EncryptionDelegation), polls: make(map[string]time.Time), sessions: make(map[string]string)}
}

// kmsFailure maps a KMS error to a public response. provider names the KMS
// provider whose configured key a missing-key response identifies, if known.
func kmsFailure(provider string, err error) response {
	// This is a failed KMS dependency, not failed API authentication or ingress.
	// Keep diagnostics on a non-5xx response so ingress preserves the JSON body.
	switch {
	case errors.Is(err, kms.ErrUnreachable):
		return fail(http.StatusFailedDependency, agentapi.EncryptionErrKMSUnreachable, "KMS is unreachable")
	case errors.Is(err, kms.ErrDenied):
		return fail(http.StatusFailedDependency, agentapi.EncryptionErrKMSDenied, "KMS denied the request")
	case errors.Is(err, kms.ErrKeyNotFound):
		message := "Configured KMS key not found"
		var missing *kms.KeyNotFoundError
		if errors.As(err, &missing) && missing.Name != "" {
			message += ": " + missing.Name
		}
		if provider != "" {
			message += " (KMS provider " + provider + ")"
		}
		return fail(http.StatusFailedDependency, "kms_error", message)
	case errors.Is(err, kms.ErrInvalidConfig), errors.Is(err, kms.ErrUnsupported):
		return invalidField("kms", domain.ReasonInvalid, "KMS configuration or requested capability is invalid")
	default:
		return fail(http.StatusFailedDependency, "kms_error", "KMS key operation failed")
	}
}

// The private protocol carries a typed classification without changing public API codes.
func kmsAgentFailure(err error) response {
	if errors.Is(err, kms.ErrKeyNotFound) {
		return fail(http.StatusFailedDependency, agentapi.EncryptionErrKMSKeyNotFound, "Configured KMS key not found")
	}
	return kmsFailure("", err)
}
func openKMS(ctx context.Context, p *domain.KMSProvider, credential []byte) (kms.Keystore, error) {
	plugin, ok := kms.Lookup(p.Type)
	if !ok {
		return nil, kms.ErrInvalidConfig
	}
	if err := plugin.ValidateCredential(credential); err != nil {
		return nil, kms.ErrInvalidConfig
	}
	return plugin.Open(ctx, p.Config, credential)
}
func keyIdentity(k kms.KeyIdentity) domain.KMSKeyIdentity {
	return domain.KMSKeyIdentity{Name: k.Name, Version: k.Version, MinDecryptVersion: k.MinDecryptVersion, Rotatable: k.Rotatable}
}

func (s *Server) kmsProvider(ctx context.Context, name string, in input) response {
	ns := domain.NormalizedNamespace(namespaceFilter(ctx))
	if name == "ListKMSProviders" {
		providers, err := s.Store.ListKMSProviders(ctx, namespaceFilter(ctx))
		if err != nil {
			return s.failure(err)
		}
		out := []any{}
		for _, p := range providers {
			if s.allowed(ctx, "kms-providers", "read", clusterObject(p.Namespace, p.Name)) {
				out = append(out, p)
			}
		}
		return listResponse(s, ctx, out, nil)
	}
	if name == "CreateKMSProvider" || name == "UpdateKMSProvider" {
		var resourceName, providerType, description string
		var public map[string]any
		var suppliedCredential *string
		if name == "CreateKMSProvider" {
			b, _ := in.Body.(*api.KMSProviderInput)
			if b == nil {
				return invalid()
			}
			resourceName, providerType, description = b.Name, string(b.Type), value(b.Description)
			public, suppliedCredential = b.Config, b.Credential
		} else {
			b, _ := in.Body.(*api.KMSProviderUpdate)
			if b == nil {
				return invalid()
			}
			resourceName, description = in.Name, value(b.Description)
			public, suppliedCredential = b.Config, b.Credential
		}
		if name == "UpdateKMSProvider" {
			current, err := s.Store.GetKMSProvider(ctx, ns, in.Name)
			if err != nil {
				return s.failure(err)
			}
			providerType = current.Type
			encryption.Zero(current.Credential)
		}
		if err := store.ValidateBackupStorageName(resourceName); err != nil {
			return s.failure(err)
		}
		plugin, ok := kms.Lookup(providerType)
		if !ok {
			return invalidField("type", domain.ReasonUnsupported, "KMS provider type is not supported")
		}
		encoded, err := json.Marshal(public)
		if err != nil {
			return invalid()
		}
		config, err := plugin.Normalize(encoded)
		if err != nil {
			return invalidField("config", domain.ReasonInvalid, "KMS public configuration is invalid")
		}
		p := domain.KMSProvider{Namespace: ns, Name: resourceName, Type: providerType, Config: config, Description: description}
		if suppliedCredential != nil {
			p.Credential = []byte(*suppliedCredential)
			defer encryption.Zero(p.Credential)
			if len(p.Credential) > 0 && plugin.ValidateCredential(p.Credential) != nil {
				return invalidField("credential", domain.ReasonInvalid, "KMS credential is invalid")
			}
		}
		status := http.StatusOK
		if name == "CreateKMSProvider" {
			err = s.Store.CreateKMSProvider(ctx, &p)
			status = http.StatusCreated
		} else {
			err = s.Store.UpdateKMSProvider(ctx, &p)
		}
		if err != nil {
			return s.failure(err)
		}
		p.UsedBy, err = s.Store.KMSProviderUsedBy(ctx, ns, p.Name)
		if err != nil {
			return s.failure(err)
		}
		return response{status: status, body: p}
	}
	p, err := s.Store.GetKMSProvider(ctx, ns, in.Name)
	if err != nil {
		return s.failure(err)
	}
	defer encryption.Zero(p.Credential)
	switch name {
	case "GetKMSProvider":
		return ok(*p)
	case "DeleteKMSProvider":
		if err := s.Store.DeleteKMSProvider(ctx, ns, in.Name); err != nil {
			return s.failure(err)
		}
		return response{status: http.StatusNoContent}
	case "VerifyKMSProvider":
		credential := p.Credential
		if b, _ := in.Body.(*api.KMSProviderVerifyRequest); b != nil && b.Credential != nil {
			credential = []byte(*b.Credential)
			defer encryption.Zero(credential)
		}
		if len(credential) == 0 {
			return invalidField("credential", domain.ReasonRequired, "a credential is required to verify this manual-only provider")
		}
		ks, probeErr := openKMS(ctx, p, credential)
		var key *domain.KMSKeyIdentity
		if probeErr == nil {
			defer ks.Close()
			var identity kms.KeyIdentity
			identity, probeErr = ks.Identity(ctx)
			if probeErr == nil {
				var plain []byte
				plain, probeErr = encryption.NewCRK()
				if probeErr == nil {
					defer encryption.Zero(plain)
					aad := []byte("karakoram/kms-verification/v1")
					var wrapped, unwrapped []byte
					wrapped, probeErr = ks.Wrap(ctx, plain, aad)
					if probeErr == nil {
						unwrapped, probeErr = ks.Unwrap(ctx, wrapped, aad)
						defer encryption.Zero(unwrapped)
					}
					if probeErr == nil && !bytes.Equal(plain, unwrapped) {
						probeErr = kms.ErrKeyMismatch
					}
				}
			}
			if probeErr == nil {
				k := keyIdentity(identity)
				key = &k
			}
		}
		message := ""
		if probeErr != nil {
			message = "KMS verification failed"
			if errors.Is(probeErr, kms.ErrUnreachable) {
				message = "KMS is unreachable"
			}
			if errors.Is(probeErr, kms.ErrDenied) {
				message = "KMS denied verification"
			}
			if errors.Is(probeErr, kms.ErrKeyNotFound) {
				message = "Configured KMS key not found"
			}
		}
		at := time.Now().UTC()
		if err := s.Store.RecordKMSVerification(store.WithEncryptionProvider(ctx, p), ns, p.Name, key, at, message); err != nil {
			return s.failure(err)
		}
		if probeErr != nil {
			return kmsFailure(p.Name, probeErr)
		}
		p.Key, p.VerifiedAt, p.VerifyError = key, &at, ""
		return ok(struct {
			Verified  bool                   `json:"verified"`
			CheckedAt time.Time              `json:"checkedAt"`
			Message   string                 `json:"message"`
			Key       *domain.KMSKeyIdentity `json:"key,omitempty"`
		}{true, at, "KMS verification succeeded", key})
	}
	return invalid()
}

func (s *Server) encryptionAdmission(ctx context.Context, p engine.Provider, c *domain.Cluster, dryRun bool) (context.Context, *response) {
	reject := func(r response) (context.Context, *response) { return ctx, &r }
	spec := c.Spec.Encryption
	if spec != nil && auth.IsMCPTraffic(ctx) {
		return reject(fail(http.StatusForbidden, "forbidden", "encrypted clusters must be created by a human through the API, CLI or UI"))
	}
	sourceOwner := ""
	var sourceEntries []domain.KeyringEntry
	if d := c.Spec.DataSource; d != nil {
		source, err := s.Store.GetCluster(ctx, domain.ClusterRef{Namespace: d.Namespace, Name: d.Cluster})
		if err == nil && source.Spec.Encryption != nil {
			sourceOwner = source.Spec.Encryption.UID
		} else if err != nil && !errors.Is(err, store.ErrNotFound) {
			return reject(s.failure(err))
		}
		if d.Backup != "" {
			backup, err := s.Store.GetBackup(ctx, domain.ClusterRef{Namespace: d.Namespace, Name: d.Cluster}, d.Backup)
			if err != nil {
				return reject(s.failure(err))
			}
			if backup.EncryptionEntry != "" {
				sourceOwner, err = s.Store.FindEncryptionOwner(ctx, d.Namespace, backup.EncryptionEntry)
				if err != nil {
					return reject(s.failure(err))
				}
			}
			physical := backup.Type != "logical"
			if spec != nil && sourceOwner == "" && physical {
				return reject(invalidField("spec.dataSource", domain.ReasonInvalid, "physical restore of unencrypted data into an encrypted cluster is not supported; use a logical copy (pg_dump/pg_restore or the engine's logical export/import)"))
			}
		} else if spec != nil && sourceOwner == "" {
			return reject(invalidField("spec.dataSource", domain.ReasonInvalid, "physical clone of unencrypted data into an encrypted cluster is not supported; use a logical export/import"))
		}
		if sourceOwner != "" {
			if spec == nil {
				return reject(invalidField("spec.encryption", domain.ReasonRequired, "an encrypted source requires an encrypted target using the same KMS provider"))
			}
			if d.Namespace != c.Namespace {
				return reject(invalidField("spec.dataSource.namespace", domain.ReasonInvalid, "encrypted restores require the source KMS provider in the same namespace"))
			}
			entries, err := s.Store.ListKeyring(ctx, sourceOwner)
			sourceEntries = entries
			if err != nil {
				return reject(s.failure(err))
			}
			if len(entries) == 0 {
				return reject(fail(409, "conflict", "Source encryption keyring is unavailable"))
			}
			for _, entry := range entries {
				if entry.KMS != spec.KMS {
					return reject(invalidField("spec.encryption.kms", domain.ReasonInvalid, "encrypted restores require the same KMS provider as the source"))
				}
			}
		}
	}
	if spec == nil {
		return ctx, nil
	}
	capable, ok := p.(engine.EncryptionCapable)
	if !ok {
		return reject(invalidField("spec.encryption", domain.ReasonUnsupported, "this engine does not support encryption at rest"))
	}
	if err := capable.ValidateEncryption(c.Spec); err != nil {
		return reject(s.failure(err))
	}
	if spec.Mode != encryption.ModeAutomatic && spec.Mode != encryption.ModeManual {
		return reject(invalidField("spec.encryption.mode", domain.ReasonInvalid, "encryption mode must be automatic or manual"))
	}
	if !spec.AcknowledgeDataLoss {
		return reject(invalidField("spec.encryption.acknowledgeDataLoss", domain.ReasonRequired, "losing the KMS key or access to the KMS makes all data of this cluster, including every backup, permanently unrecoverable"))
	}
	provider, err := s.Store.GetKMSProvider(ctx, c.Namespace, spec.KMS)
	if err != nil {
		return reject(s.failure(err))
	}
	defer encryption.Zero(provider.Credential)
	credential := provider.Credential
	if spec.Mode == encryption.ModeManual {
		credential = spec.Credential
	}
	defer encryption.Zero(spec.Credential)
	if len(credential) == 0 {
		return reject(invalidField("spec.encryption.credential", domain.ReasonRequired, "automatic mode requires a stored KMS credential; manual mode requires a one-time credential"))
	}
	ks, err := openKMS(ctx, provider, credential)
	if err != nil {
		return reject(kmsFailure(provider.Name, err))
	}
	defer ks.Close()
	// Read the key before wrapping: Transit encrypt may upsert a deleted key,
	// or refuse that upsert as a denial, and neither names the missing key.
	identity, err := ks.Identity(ctx)
	if err != nil {
		return reject(kmsFailure(provider.Name, err))
	}
	uid := make([]byte, 16)
	if _, err = rand.Read(uid); err != nil {
		return reject(s.failure(err))
	}
	spec.UID = hex.EncodeToString(uid)
	entryID := spec.UID + "-1"
	crk, err := encryption.NewCRK()
	if err != nil {
		return reject(s.failure(err))
	}
	defer encryption.Zero(crk)
	wrapped, err := ks.Wrap(ctx, crk, encryption.WrapAAD(spec.UID, entryID))
	if err != nil {
		return reject(kmsFailure(provider.Name, err))
	}
	unwrapped, err := ks.Unwrap(ctx, wrapped, encryption.WrapAAD(spec.UID, entryID))
	defer encryption.Zero(unwrapped)
	if err != nil {
		return reject(kmsFailure(provider.Name, err))
	}
	if !bytes.Equal(crk, unwrapped) {
		return reject(kmsFailure(provider.Name, kms.ErrKeyMismatch))
	}
	at := time.Now().UTC()
	spec.AcknowledgedBy, spec.AcknowledgedAt = store.Actor(ctx), &at
	spec.Credential = nil
	entry := domain.KeyringEntry{ID: entryID, ClusterUID: spec.UID, Owner: spec.UID, KMS: spec.KMS, Key: keyIdentity(identity), KCV: encryption.KCV(crk), Wrapped: wrapped, CreatedAt: at}
	c.Status.Encryption = &domain.ClusterEncryptionStatus{Mode: spec.Mode, KMS: spec.KMS, State: encryption.StateLocked, Keys: []domain.ClusterKeyState{{ID: entryID, KMSKey: entry.Key, KCV: entry.KCV, Active: true}}}
	for _, imported := range sourceEntries {
		c.Status.Encryption.Keys = append(c.Status.Encryption.Keys, domain.ClusterKeyState{ID: imported.ID, KMSKey: imported.Key, KCV: imported.KCV, Imported: true})
	}
	if spec.Mode == encryption.ModeAutomatic && s.encryptionSamePlatform(ctx, c.Namespace) {
		c.Status.Conditions = append(c.Status.Conditions, domain.Condition{Type: "EncryptionKeyReachableFromPlatform", Status: "True", Reason: "AutomaticUnlock", Message: "The control plane may run on the same platform as this cluster; its stored KMS credential makes the key reachable from that platform", LastTransitionTime: at})
	}
	if !dryRun {
		ctx = store.WithEncryptionCreate(ctx, []domain.KeyringEntry{entry}, sourceOwner)
		ctx = store.WithEncryptionProvider(ctx, provider)
	}
	return ctx, nil
}
func (s *Server) encryptionSamePlatform(ctx context.Context, namespace string) bool {
	cp := os.Getenv("KARAKORAM_CONTROL_PLANE_PLATFORM")
	if cp == "" {
		if os.Getenv("projectId") != "" || os.Getenv("serviceId") != "" {
			cp = "zerops"
		} else if os.Getenv("NOMAD_ALLOC_ID") != "" {
			cp = "nomad"
		}
	}
	backend := "zerops"
	if n, err := s.Store.GetNamespace(ctx, namespace); err == nil && n.Backend != "" {
		backend = n.Backend
	}
	return cp == "" || cp == backend
}

func encryptionMemberKey(uid, member string) string { return uid + "/" + member }
func (s *Server) clusterEncryption(ctx context.Context, name string, in input) response {
	c, err := s.Store.GetCluster(ctx, clusterRef(ctx, in.Cluster))
	if err != nil {
		return s.failure(err)
	}
	if c.Spec.Encryption == nil {
		return fail(http.StatusNotFound, agentapi.EncryptionErrNotEncrypted, "Cluster is not encrypted")
	}
	ctx = store.WithClusterSnapshot(ctx, c)
	credential := []byte(nil)
	var ttlSeconds *int
	if name == "RotateClusterEncryption" {
		if b, _ := in.Body.(*api.ClusterEncryptionRotateRequest); b != nil && b.Credential != nil {
			credential = []byte(*b.Credential)
		}
	} else {
		b, _ := in.Body.(*api.ClusterUnlockRequest)
		if b == nil {
			return invalid()
		}
		credential, ttlSeconds = []byte(value(b.Credential)), b.TtlSeconds
	}
	defer encryption.Zero(credential)
	if name == "RotateClusterEncryption" {
		if c.Spec.Encryption.Mode == encryption.ModeManual && len(credential) == 0 {
			return invalidField("credential", domain.ReasonRequired, "manual encryption rotation requires a one-time KMS credential")
		}
		id, err := secrets.RandomString(24)
		if err != nil {
			return s.failure(err)
		}
		op := domain.Operation{ID: id, Namespace: c.Namespace, Cluster: c.Name, Kind: encryptionRotateOperation, Actor: store.Actor(ctx)}
		ApplyMaintenanceOverride(ctx, &op)
		if c.Spec.Encryption.Mode == encryption.ModeManual {
			engine.PutEncryptionRotationCredential(id, credential)
		}
		if err := s.Store.EnqueueOperation(ctx, &op); err != nil {
			encryption.Zero(engine.TakeEncryptionRotationCredential(id))
			return s.failure(err)
		}
		s.trigger(ctx, c.Ref())
		return response{status: http.StatusAccepted, body: operationAPI(op), operationID: op.ID}
	}
	if len(credential) == 0 {
		return invalidField("credential", domain.ReasonRequired, "unlock requires a one-time KMS credential")
	}
	ttl := 600
	if ttlSeconds != nil {
		ttl = *ttlSeconds
	}
	if ttl < 1 || ttl > 3600 {
		return invalidField("ttlSeconds", domain.ReasonInvalid, "unlock TTL must be between 1 and 3600 seconds")
	}
	p, err := s.Registry.Get(c.Spec.Provider)
	if err != nil {
		return s.failure(err)
	}
	reasons := make(map[string]string)
	unlockConflict := func() response {
		if s.allowed(ctx, "clusters", "read", clusterObject(c.Namespace, c.Name)) {
			return failDetails(http.StatusConflict, "conflict", "No Locked data members are eligible for unlock", map[string]any{"members": reasons})
		}
		return fail(http.StatusConflict, "conflict", "No Locked data members are eligible for unlock")
	}
	memberSessions := make(map[string]string)
	for _, member := range encryptionDataMembers(p, c) {
		session, reason := encryptionUnlockEligibility(c, member, time.Now())
		if reason != "" {
			reasons[member] = reason
		} else {
			memberSessions[member] = session
		}
	}
	if len(memberSessions) == 0 {
		return unlockConflict()
	}
	provider, err := s.Store.GetKMSProvider(ctx, c.Namespace, c.Spec.Encryption.KMS)
	if err != nil {
		return s.failure(err)
	}
	encryption.Zero(provider.Credential)
	ks, err := openKMS(ctx, provider, credential)
	if err != nil {
		return kmsFailure(provider.Name, err)
	}
	defer ks.Close()
	entries, err := s.Store.ListKeyring(ctx, c.Spec.Encryption.UID)
	if err != nil {
		return s.failure(err)
	}
	members := []string{}
	pending := make(map[string][]agentapi.EncryptionDelegation)
	defer func() {
		for _, delegations := range pending {
			for _, d := range delegations {
				encryption.Zero(d.Handle)
			}
		}
	}()
	expiry := time.Now().UTC().Add(time.Duration(ttl) * time.Second)
	for _, member := range encryptionDataMembers(p, c) {
		if _, eligible := memberSessions[member]; !eligible {
			continue
		}
		for _, entry := range entries {
			delegation, err := ks.Delegate(ctx, entry.Wrapped, encryption.WrapAAD(entry.ClusterUID, entry.ID), time.Duration(ttl)*time.Second)
			if err != nil {
				return kmsFailure(provider.Name, err)
			}
			if delegation.ExpiresAt.Before(expiry) {
				expiry = delegation.ExpiresAt
			}
			key := encryptionMemberKey(c.Spec.Encryption.UID, member)
			pending[key] = append(pending[key], agentapi.EncryptionDelegation{Entry: entry.ID, Handle: delegation.Handle, ExpiresAt: delegation.ExpiresAt})
		}
	}
	s.encryptionState.Lock()
	current, err := s.Store.GetCluster(ctx, c.Ref())
	if err != nil {
		s.encryptionState.Unlock()
		return s.failure(err)
	}
	for _, member := range encryptionDataMembers(p, c) {
		key := encryptionMemberKey(c.Spec.Encryption.UID, member)
		delegations := pending[key]
		if len(delegations) == 0 {
			continue
		}
		session, reason := encryptionUnlockEligibility(current, member, time.Now())
		switch {
		case s.closed:
			reason = "Control plane is shutting down"
		case current.Spec.Encryption == nil || current.Spec.Encryption.UID != c.Spec.Encryption.UID:
			reason = "Cluster encryption identity changed"
		case reason == "" && session != memberSessions[member]:
			reason = "Agent session changed; submit a new human unlock request"
		}
		if reason != "" {
			reasons[member] = reason
			continue
		}
		for _, old := range s.pending[key] {
			encryption.Zero(old.Handle)
		}
		s.pending[key] = delegations
		s.sessions[key] = session
		delete(pending, key)
		members = append(members, member)
	}
	s.encryptionState.Unlock()
	if len(members) == 0 {
		return unlockConflict()
	}
	s.expireDelegations()
	return ok(struct {
		Members   []string  `json:"members"`
		ExpiresAt time.Time `json:"expiresAt"`
	}{members, expiry})
}
func (s *Server) expireDelegations() {
	s.encryptionState.Lock()
	defer s.encryptionState.Unlock()
	if s.cleanupTimer != nil {
		s.cleanupTimer.Stop()
		s.cleanupTimer = nil
	}
	if s.closed {
		return
	}
	now := time.Now()
	var next time.Time
	for key, delegations := range s.pending {
		expired := false
		for _, d := range delegations {
			if !now.Before(d.ExpiresAt) {
				expired = true
				break
			}
		}
		if !expired {
			for _, d := range delegations {
				if next.IsZero() || d.ExpiresAt.Before(next) {
					next = d.ExpiresAt
				}
			}
		}
		if expired {
			for _, d := range delegations {
				encryption.Zero(d.Handle)
			}
			delete(s.pending, key)
			delete(s.sessions, key)
		}
	}
	if !next.IsZero() {
		s.cleanupTimer = time.AfterFunc(time.Until(next), s.expireDelegations)
	}
}

// encryptionUnlockEligibility returns only fixed, non-secret state diagnostics.
func encryptionUnlockEligibility(c *domain.Cluster, name string, at time.Time) (string, string) {
	for _, member := range c.Status.Members {
		if member.Name != name {
			continue
		}
		state := member.Agent.Encryption
		switch state {
		case encryption.StateLocked, encryption.StateUnlocked, encryption.StateUnlocking, encryption.StateKeyMismatch, encryption.StateKMSUnreachable, encryption.StateKMSKeyNotFound:
		default:
			state = "Unknown"
		}
		if !member.Agent.Healthy || member.Agent.LastSeen.IsZero() || member.Agent.LastSeen.After(at) || at.Sub(member.Agent.LastSeen) > engine.ReadinessMaxAge {
			return "", state + ": agent status is stale or unavailable"
		}
		if state != encryption.StateLocked {
			return "", state + ": member is not Locked"
		}
		if member.Agent.EncryptionSession == "" {
			return "", "Locked: agent session is unavailable"
		}
		return member.Agent.EncryptionSession, ""
	}
	return "", "Unknown: encryption report is unavailable"
}

// encryptionRestoreAdmission never silently imports keys into an existing target.
func (s *Server) encryptionRestoreAdmission(ctx context.Context, target *domain.Cluster, source domain.ClusterRef, backupName string) *response {
	reject := func(message string) *response {
		r := invalidField("source", domain.ReasonInvalid, message)
		return &r
	}
	entryID, owner := "", ""
	through := time.Now()
	if backupName != "" {
		backup, err := s.Store.GetBackup(ctx, source, backupName)
		if err != nil {
			r := s.failure(err)
			return &r
		}
		entryID = backup.EncryptionEntry
		if entryID != "" {
			if backup.CompletedAt == nil || backup.CompletedAt.IsZero() {
				return reject("encrypted backup completion time is unavailable; its required key catalogue cannot be established")
			}
			through = *backup.CompletedAt
		}
	} else {
		cluster, err := s.Store.GetCluster(ctx, source)
		if err != nil {
			r := s.failure(err)
			return &r
		}
		if cluster.Spec.Encryption != nil {
			owner = cluster.Spec.Encryption.UID
			entryID = owner + "-1"
		}
	}
	if entryID == "" {
		if target.Spec.Encryption != nil {
			return reject("restoring unencrypted data into an encrypted target is not supported; use a logical copy into a new encrypted cluster")
		}
		return nil
	}
	if target.Spec.Encryption == nil {
		return reject("an encrypted backup requires an encrypted target using the same KMS provider")
	}
	if domain.NormalizedNamespace(source.Namespace) != domain.NormalizedNamespace(target.Namespace) {
		return reject("encrypted restores require the same namespace and KMS provider")
	}
	if owner == "" {
		var err error
		owner, err = s.Store.FindEncryptionOwner(ctx, source.Namespace, entryID)
		if err != nil {
			return reject("source encryption keyring is unavailable")
		}
	}
	keys, err := s.Store.ListKeyring(ctx, owner)
	if err != nil {
		r := s.failure(err)
		return &r
	}
	for _, key := range keys {
		if key.ID != entryID {
			continue
		}
		if key.KMS != target.Spec.Encryption.KMS {
			return reject("encrypted restores require the same KMS provider as the backup")
		}
		complete, err := s.Store.HasEncryptionRecords(ctx, target.Spec.Encryption.UID, owner, entryID, through)
		if err != nil {
			r := s.failure(err)
			return &r
		}
		if !complete {
			return reject("target does not own or import the backup keyring and engine-key records; create a new encrypted cluster from this backup")
		}
		return nil
	}
	return reject("source encryption keyring entry is unavailable")
}
